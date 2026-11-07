from __future__ import annotations

import asyncio
import os
import re
import signal
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal, Protocol
from urllib.parse import quote, urlsplit

import httpx
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from pydantic import StringConstraints
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.types import ContractModel, NonEmptyStr

BASELINE_COMMIT = "5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0"
MIGRATION_HEAD = "0018_m1a_worker_execution"
COMMAND_TIMEOUT_SECONDS = 5.0
SERVICE_TIMEOUT_SECONDS = 5.0
PROCESS_TERMINATE_GRACE_SECONDS = 0.2
PROCESS_KILL_REAP_SECONDS = 0.5

Scope = Literal["local", "integration", "live"]
SHA1Hex = Annotated[
    str,
    StringConstraints(strip_whitespace=True, to_lower=True, pattern=r"^[0-9a-f]{40}$"),
]


class PreflightStatus(StrEnum):
    READY = "ready"
    UNAVAILABLE = "unavailable"
    MISCONFIGURED = "misconfigured"


class PreflightCheck(ContractModel):
    check_id: NonEmptyStr
    required_for: tuple[Scope, ...]
    status: PreflightStatus
    detail: NonEmptyStr


class PreflightReport(ContractModel):
    schema_version: Literal["project-preflight-v1"]
    commit_sha: SHA1Hex
    checks: tuple[PreflightCheck, ...]
    local_status: PreflightStatus
    integration_status: PreflightStatus
    live_status: PreflightStatus


@dataclass(frozen=True, slots=True)
class ProbeResult:
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool


class CommandProbe(Protocol):
    async def run(
        self, argv: tuple[str, ...], *, timeout_seconds: float
    ) -> ProbeResult: ...


class ServiceProbe(Protocol):
    async def postgres(self, settings: Settings) -> PreflightCheck: ...

    async def redis(self, settings: Settings) -> PreflightCheck: ...

    async def object_storage(self, settings: Settings) -> PreflightCheck: ...


class _ManagedService(Protocol):
    async def probe(self) -> None: ...

    async def close(self) -> None: ...


class _ManagedServiceFactory(Protocol):
    def postgres(self, settings: Settings) -> _ManagedService: ...

    def redis(self, settings: Settings) -> _ManagedService: ...

    def object_storage(self, settings: Settings) -> _ManagedService: ...


class _SubprocessCommandProbe:
    def __init__(
        self,
        *,
        cwd: Path,
        platform_name: str = os.name,
    ) -> None:
        self._cwd = cwd
        self._platform_name = platform_name

    async def run(
        self, argv: tuple[str, ...], *, timeout_seconds: float
    ) -> ProbeResult:
        if self._platform_name != "posix":
            return ProbeResult(exit_code=126, stdout="", stderr="", timed_out=False)
        try:
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=self._cwd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except FileNotFoundError:
            return ProbeResult(exit_code=127, stdout="", stderr="", timed_out=False)
        except OSError:
            return ProbeResult(exit_code=126, stdout="", stderr="", timed_out=False)

        communication = asyncio.create_task(process.communicate())
        try:
            done, _ = await asyncio.wait({communication}, timeout=timeout_seconds)
        except asyncio.CancelledError:
            await self._finish_cleanup_despite_cancellation(process, communication)
            raise
        if communication not in done:
            await self._finish_cleanup_despite_cancellation(process, communication)
            return ProbeResult(exit_code=124, stdout="", stderr="", timed_out=True)
        stdout, stderr = communication.result()
        return ProbeResult(
            exit_code=process.returncode or 0,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
            timed_out=False,
        )

    async def _finish_cleanup_despite_cancellation(
        self,
        process: asyncio.subprocess.Process,
        communication: asyncio.Task[tuple[bytes, bytes]],
    ) -> None:
        cleanup = asyncio.create_task(self._stop_process(process, communication))
        cancelled = False
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                cancelled = True
        try:
            cleanup.result()
        except BaseException:
            pass
        if cancelled:
            raise asyncio.CancelledError

    async def _stop_process(
        self,
        process: asyncio.subprocess.Process,
        communication: asyncio.Task[tuple[bytes, bytes]],
    ) -> None:
        reap = asyncio.create_task(process.wait())
        for signal_number, timeout_seconds in (
            (signal.SIGTERM, PROCESS_TERMINATE_GRACE_SECONDS),
            (signal.SIGKILL, PROCESS_KILL_REAP_SECONDS),
        ):
            try:
                os.killpg(process.pid, signal_number)
            except OSError:
                pass
            done, _ = await asyncio.wait({communication}, timeout=timeout_seconds)
            if communication in done:
                communication.result()
                reap_done, _ = await asyncio.wait(
                    {reap}, timeout=PROCESS_KILL_REAP_SECONDS
                )
                if reap in reap_done:
                    reap.result()
                else:
                    reap.cancel()
                    reap.add_done_callback(_consume_task_result)
                return
        communication.cancel()
        communication.add_done_callback(_consume_task_result)
        reap_done, _ = await asyncio.wait({reap}, timeout=PROCESS_KILL_REAP_SECONDS)
        if reap in reap_done:
            reap.result()
        else:
            reap.cancel()
            reap.add_done_callback(_consume_task_result)
            raise RuntimeError("command leader was not reaped")


def _build_object_storage_head_request(settings: Settings) -> AWSRequest:
    endpoint = str(settings.object_store_endpoint).rstrip("/")
    bucket_url = f"{endpoint}/{quote(settings.object_store_bucket, safe='')}"
    request = AWSRequest(method="HEAD", url=bucket_url)
    signer = S3SigV4Auth(
        Credentials(
            settings.object_store_access_key.get_secret_value(),
            settings.object_store_secret_key.get_secret_value(),
        ),
        "s3",
        settings.object_store_region,
    )
    signer.add_auth(request)
    return request


@dataclass(slots=True)
class _PostgresManagedService:
    engine: AsyncEngine

    async def probe(self) -> None:
        async with self.engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    async def close(self) -> None:
        await self.engine.dispose()


@dataclass(slots=True)
class _RedisManagedService:
    client: Redis

    async def probe(self) -> None:
        await self.client.ping()

    async def close(self) -> None:
        await self.client.aclose()


@dataclass(slots=True)
class _ObjectStorageManagedService:
    client: httpx.AsyncClient
    request: AWSRequest

    async def probe(self) -> None:
        response = await self.client.head(
            self.request.url,
            headers=dict(self.request.headers.items()),
        )
        response.raise_for_status()

    async def close(self) -> None:
        await self.client.aclose()


class _ProductionManagedServiceFactory:
    def postgres(self, settings: Settings) -> _ManagedService:
        return _PostgresManagedService(
            create_async_engine(
                settings.database_url.get_secret_value(),
                pool_pre_ping=True,
                poolclass=NullPool,
            )
        )

    def redis(self, settings: Settings) -> _ManagedService:
        return _RedisManagedService(
            Redis.from_url(
                settings.redis_url.get_secret_value(),
                socket_connect_timeout=SERVICE_TIMEOUT_SECONDS,
                socket_timeout=SERVICE_TIMEOUT_SECONDS,
            )
        )

    def object_storage(self, settings: Settings) -> _ManagedService:
        return _ObjectStorageManagedService(
            client=httpx.AsyncClient(
                follow_redirects=False,
                timeout=httpx.Timeout(SERVICE_TIMEOUT_SECONDS),
                trust_env=False,
            ),
            request=_build_object_storage_head_request(settings),
        )


def _consume_task_result[T](task: asyncio.Future[T]) -> None:
    if not task.cancelled():
        task.exception()


async def _hard_bounded(awaitable: Awaitable[object], timeout_seconds: float) -> bool:
    task: asyncio.Future[object] = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=timeout_seconds)
    if task not in done:
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=timeout_seconds)
        if task not in done:
            task.add_done_callback(_consume_task_result)
            return False
    try:
        task.result()
    except BaseException:
        return False
    return True


class _ProductionServiceProbe:
    def __init__(
        self,
        *,
        factory: _ManagedServiceFactory | None = None,
        operation_timeout_seconds: float = SERVICE_TIMEOUT_SECONDS,
        cleanup_timeout_seconds: float = SERVICE_TIMEOUT_SECONDS,
    ) -> None:
        self._factory = factory or _ProductionManagedServiceFactory()
        self._operation_timeout_seconds = operation_timeout_seconds
        self._cleanup_timeout_seconds = cleanup_timeout_seconds

    async def postgres(self, settings: Settings) -> PreflightCheck:
        return await self._probe_service(
            factory=self._factory.postgres,
            settings=settings,
            check_id="postgres.connectivity",
            ready_detail="postgres_reachable",
            unavailable_detail="postgres_unavailable",
        )

    async def redis(self, settings: Settings) -> PreflightCheck:
        return await self._probe_service(
            factory=self._factory.redis,
            settings=settings,
            check_id="redis.connectivity",
            ready_detail="redis_reachable",
            unavailable_detail="redis_unavailable",
        )

    async def object_storage(self, settings: Settings) -> PreflightCheck:
        return await self._probe_service(
            factory=self._factory.object_storage,
            settings=settings,
            check_id="object_storage.connectivity",
            ready_detail="object_storage_reachable",
            unavailable_detail="object_storage_unavailable",
        )

    async def _probe_service(
        self,
        *,
        factory: Callable[[Settings], _ManagedService],
        settings: Settings,
        check_id: str,
        ready_detail: str,
        unavailable_detail: str,
    ) -> PreflightCheck:
        try:
            resource = factory(settings)
        except Exception:
            return _integration_check(
                check_id, PreflightStatus.UNAVAILABLE, unavailable_detail
            )
        operation_ok = await _hard_bounded(
            resource.probe(), self._operation_timeout_seconds
        )
        cleanup_ok = await _hard_bounded(
            resource.close(), self._cleanup_timeout_seconds
        )
        return _integration_check(
            check_id,
            PreflightStatus.READY
            if operation_ok and cleanup_ok
            else PreflightStatus.UNAVAILABLE,
            ready_detail if operation_ok and cleanup_ok else unavailable_detail,
        )


def _local_check(
    check_id: str, status: PreflightStatus, detail: str
) -> PreflightCheck:
    return PreflightCheck(
        check_id=check_id,
        required_for=("local",),
        status=status,
        detail=detail,
    )


def _integration_check(
    check_id: str, status: PreflightStatus, detail: str
) -> PreflightCheck:
    return PreflightCheck(
        check_id=check_id,
        required_for=("integration",),
        status=status,
        detail=detail,
    )


def _live_check(check_id: str, detail: str) -> PreflightCheck:
    return PreflightCheck(
        check_id=check_id,
        required_for=("live",),
        status=PreflightStatus.UNAVAILABLE,
        detail=detail,
    )


def _status_for_scope(checks: tuple[PreflightCheck, ...], scope: Scope) -> PreflightStatus:
    statuses = {check.status for check in checks if scope in check.required_for}
    if PreflightStatus.MISCONFIGURED in statuses:
        return PreflightStatus.MISCONFIGURED
    if PreflightStatus.UNAVAILABLE in statuses:
        return PreflightStatus.UNAVAILABLE
    return PreflightStatus.READY


def _url_has_network_target(raw_url: str, schemes: set[str]) -> bool:
    try:
        parsed = urlsplit(raw_url)
        host = parsed.hostname
    except ValueError:
        return False
    return parsed.scheme in schemes and host is not None and bool(parsed.path.strip("/"))


def _settings_are_valid(settings: Settings | None) -> bool:
    if settings is None:
        return False
    try:
        Settings.model_validate(settings.model_dump(mode="python"))
        database_urls = (
            settings.database_url.get_secret_value(),
            settings.migration_database_url.get_secret_value(),
            settings.test_database_url.get_secret_value(),
        )
        if not all(
            _url_has_network_target(url, {"postgresql", "postgresql+asyncpg"})
            for url in database_urls
        ):
            return False
        redis = urlsplit(settings.redis_url.get_secret_value())
        if redis.scheme not in {"redis", "rediss"} or redis.hostname is None:
            return False
        object_endpoint = urlsplit(str(settings.object_store_endpoint))
        if (
            object_endpoint.scheme not in {"http", "https"}
            or object_endpoint.hostname is None
            or object_endpoint.username is not None
            or object_endpoint.password is not None
        ):
            return False
    except (AttributeError, TypeError, ValueError):
        return False
    return True


def _normalized_service_check(
    check: PreflightCheck,
    *,
    check_id: str,
    ready_detail: str,
    unavailable_detail: str,
    misconfigured_detail: str,
) -> PreflightCheck:
    detail_by_status = {
        PreflightStatus.READY: ready_detail,
        PreflightStatus.UNAVAILABLE: unavailable_detail,
        PreflightStatus.MISCONFIGURED: misconfigured_detail,
    }
    if check.check_id != check_id or check.required_for != ("integration",):
        return _integration_check(
            check_id, PreflightStatus.MISCONFIGURED, misconfigured_detail
        )
    return _integration_check(check_id, check.status, detail_by_status[check.status])


async def _bounded[T](awaitable: Awaitable[T]) -> T:
    return await asyncio.wait_for(awaitable, timeout=SERVICE_TIMEOUT_SECONDS)


def _resolve_project_root(project_root: Path) -> Path:
    return project_root.resolve(strict=True)


class PreflightCollector:
    def __init__(
        self, *, command_probe: CommandProbe, service_probe: ServiceProbe
    ) -> None:
        self._command_probe = command_probe
        self._service_probe = service_probe

    async def collect(
        self, *, project_root: Path, settings: Settings | None
    ) -> PreflightReport:
        root = _resolve_project_root(project_root)
        commit_result = await self._command_probe.run(
            ("git", "rev-parse", "HEAD"), timeout_seconds=COMMAND_TIMEOUT_SECONDS
        )
        commit_sha = commit_result.stdout.strip().lower()
        if commit_result.exit_code != 0 or re.fullmatch(r"[0-9a-f]{40}", commit_sha) is None:
            raise RuntimeError("preflight_commit_unavailable")

        checks: list[PreflightCheck] = []
        checks.extend(await self._local_checks(root=root, settings=settings))
        checks.extend(await self._integration_checks(settings=settings))
        checks.extend(
            (
                _live_check("feishu.live_scope", "feishu_live_scope_not_approved"),
                _live_check("model.live_scope", "model_live_scope_not_approved"),
                _live_check(
                    "connector.live_scope", "connector_live_scope_not_approved"
                ),
            )
        )
        frozen_checks = tuple(checks)
        return PreflightReport(
            schema_version="project-preflight-v1",
            commit_sha=commit_sha,
            checks=frozen_checks,
            local_status=_status_for_scope(frozen_checks, "local"),
            integration_status=_status_for_scope(frozen_checks, "integration"),
            live_status=_status_for_scope(frozen_checks, "live"),
        )

    async def _local_checks(
        self, *, root: Path, settings: Settings | None
    ) -> tuple[PreflightCheck, ...]:
        branch = await self._command_probe.run(
            ("git", "branch", "--show-current"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        if branch.exit_code != 0 or branch.timed_out:
            branch_check = _local_check(
                "git.branch", PreflightStatus.UNAVAILABLE, "git_branch_unavailable"
            )
        elif branch.stdout.strip() != "main":
            branch_check = _local_check(
                "git.branch", PreflightStatus.MISCONFIGURED, "git_branch_not_main"
            )
        else:
            branch_check = _local_check(
                "git.branch", PreflightStatus.READY, "git_branch_main"
            )

        ancestor = await self._command_probe.run(
            ("git", "merge-base", "--is-ancestor", BASELINE_COMMIT, "HEAD"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        if ancestor.exit_code == 0 and not ancestor.timed_out:
            ancestor_check = _local_check(
                "git.baseline_ancestor",
                PreflightStatus.READY,
                "baseline_commit_is_ancestor",
            )
        elif ancestor.exit_code == 1 and not ancestor.timed_out:
            ancestor_check = _local_check(
                "git.baseline_ancestor",
                PreflightStatus.MISCONFIGURED,
                "baseline_commit_not_ancestor",
            )
        else:
            ancestor_check = _local_check(
                "git.baseline_ancestor",
                PreflightStatus.UNAVAILABLE,
                "baseline_ancestor_unavailable",
            )

        clean = await self._command_probe.run(
            ("git", "status", "--porcelain"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        if clean.exit_code != 0 or clean.timed_out:
            clean_check = _local_check(
                "git.clean", PreflightStatus.UNAVAILABLE, "git_status_unavailable"
            )
        elif clean.stdout:
            clean_check = _local_check(
                "git.clean", PreflightStatus.MISCONFIGURED, "working_tree_dirty"
            )
        else:
            clean_check = _local_check(
                "git.clean", PreflightStatus.READY, "working_tree_clean"
            )

        python = await self._command_probe.run(
            (sys.executable, "--version"), timeout_seconds=COMMAND_TIMEOUT_SECONDS
        )
        version_match = re.search(r"Python\s+(\d+)\.(\d+)", python.stdout + python.stderr)
        if python.exit_code != 0 or python.timed_out or version_match is None:
            python_check = _local_check(
                "python.version",
                PreflightStatus.UNAVAILABLE,
                "python_version_unavailable",
            )
        elif (int(version_match.group(1)), int(version_match.group(2))) not in {
            (3, 12),
            (3, 13),
        }:
            python_check = _local_check(
                "python.version",
                PreflightStatus.MISCONFIGURED,
                "python_version_unsupported",
            )
        else:
            python_check = _local_check(
                "python.version", PreflightStatus.READY, "python_version_supported"
            )

        uv_lock_check = _local_check(
            "uv.lock",
            PreflightStatus.READY
            if (root / "uv.lock").is_file()
            else PreflightStatus.MISCONFIGURED,
            "uv_lock_present"
            if (root / "uv.lock").is_file()
            else "uv_lock_missing",
        )
        package = await self._command_probe.run(
            (sys.executable, "-c", "import app"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        if package.timed_out or package.exit_code in {126, 127}:
            package_check = _local_check(
                "package.import",
                PreflightStatus.UNAVAILABLE,
                "package_import_unavailable",
            )
        elif package.exit_code != 0:
            package_check = _local_check(
                "package.import",
                PreflightStatus.MISCONFIGURED,
                "package_import_failed",
            )
        else:
            package_check = _local_check(
                "package.import", PreflightStatus.READY, "package_importable"
            )

        settings_valid = _settings_are_valid(settings)
        config_check = _local_check(
            "config.required_keys",
            PreflightStatus.READY
            if settings_valid
            else PreflightStatus.MISCONFIGURED,
            "required_config_present"
            if settings_valid
            else ("required_config_missing" if settings is None else "required_config_invalid"),
        )
        gitleaks = await self._command_probe.run(
            ("gitleaks", "version"), timeout_seconds=COMMAND_TIMEOUT_SECONDS
        )
        gitleaks_check = _local_check(
            "secret.gitleaks",
            PreflightStatus.READY
            if gitleaks.exit_code == 0 and not gitleaks.timed_out
            else PreflightStatus.UNAVAILABLE,
            "gitleaks_available"
            if gitleaks.exit_code == 0 and not gitleaks.timed_out
            else "gitleaks_unavailable",
        )
        return (
            branch_check,
            ancestor_check,
            clean_check,
            python_check,
            uv_lock_check,
            package_check,
            config_check,
            gitleaks_check,
        )

    async def _integration_checks(
        self, *, settings: Settings | None
    ) -> tuple[PreflightCheck, ...]:
        docker = await self._command_probe.run(
            ("docker", "info", "--format", "{{json .ServerVersion}}"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        docker_check = _integration_check(
            "docker.daemon",
            PreflightStatus.READY
            if docker.exit_code == 0 and not docker.timed_out
            else PreflightStatus.UNAVAILABLE,
            "docker_daemon_available"
            if docker.exit_code == 0 and not docker.timed_out
            else "docker_daemon_unavailable",
        )

        if not _settings_are_valid(settings) or settings is None:
            return (
                docker_check,
                _integration_check(
                    "postgres.connectivity",
                    PreflightStatus.MISCONFIGURED,
                    "postgres_configuration_invalid",
                ),
                _integration_check(
                    "postgres.migration_head",
                    PreflightStatus.MISCONFIGURED,
                    "migration_configuration_invalid",
                ),
                _integration_check(
                    "redis.connectivity",
                    PreflightStatus.MISCONFIGURED,
                    "redis_configuration_invalid",
                ),
                _integration_check(
                    "object_storage.connectivity",
                    PreflightStatus.MISCONFIGURED,
                    "object_storage_configuration_invalid",
                ),
            )

        postgres_check = await self._safe_service_check(
            self._service_probe.postgres(settings),
            check_id="postgres.connectivity",
            ready_detail="postgres_reachable",
            unavailable_detail="postgres_unavailable",
            misconfigured_detail="postgres_configuration_invalid",
        )
        migration = await self._command_probe.run(
            (sys.executable, "-m", "alembic", "current"),
            timeout_seconds=COMMAND_TIMEOUT_SECONDS,
        )
        if migration.exit_code != 0 or migration.timed_out:
            migration_check = _integration_check(
                "postgres.migration_head",
                PreflightStatus.UNAVAILABLE,
                "migration_head_unavailable",
            )
        elif re.search(rf"\b{re.escape(MIGRATION_HEAD)}\b", migration.stdout) is None:
            migration_check = _integration_check(
                "postgres.migration_head",
                PreflightStatus.MISCONFIGURED,
                "migration_head_mismatch",
            )
        else:
            migration_check = _integration_check(
                "postgres.migration_head",
                PreflightStatus.READY,
                "migration_head_current",
            )
        redis_check = await self._safe_service_check(
            self._service_probe.redis(settings),
            check_id="redis.connectivity",
            ready_detail="redis_reachable",
            unavailable_detail="redis_unavailable",
            misconfigured_detail="redis_configuration_invalid",
        )
        object_storage_check = await self._safe_service_check(
            self._service_probe.object_storage(settings),
            check_id="object_storage.connectivity",
            ready_detail="object_storage_reachable",
            unavailable_detail="object_storage_unavailable",
            misconfigured_detail="object_storage_configuration_invalid",
        )
        return (
            docker_check,
            postgres_check,
            migration_check,
            redis_check,
            object_storage_check,
        )

    @staticmethod
    async def _safe_service_check(
        awaitable: Awaitable[PreflightCheck],
        *,
        check_id: str,
        ready_detail: str,
        unavailable_detail: str,
        misconfigured_detail: str,
    ) -> PreflightCheck:
        try:
            check = await _bounded(awaitable)
        except Exception:
            return _integration_check(
                check_id, PreflightStatus.UNAVAILABLE, unavailable_detail
            )
        return _normalized_service_check(
            check,
            check_id=check_id,
            ready_detail=ready_detail,
            unavailable_detail=unavailable_detail,
            misconfigured_detail=misconfigured_detail,
        )


async def collect_preflight(
    *, project_root: Path, settings: Settings | None
) -> PreflightReport:
    collector = PreflightCollector(
        command_probe=_SubprocessCommandProbe(cwd=project_root),
        service_probe=_ProductionServiceProbe(),
    )
    return await collector.collect(project_root=project_root, settings=settings)

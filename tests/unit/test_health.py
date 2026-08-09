import asyncio
from collections.abc import Awaitable, Callable
from time import monotonic
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings

ReadinessCheck = Callable[[], Awaitable[None]]


def _create_app(
    *,
    readiness_checks: dict[str, ReadinessCheck] | None = None,
    readiness_timeout_seconds: float | None = None,
) -> Any:
    try:
        from app.main import create_app
    except ImportError as exc:
        pytest.fail(f"create_app is not implemented: {exc}")

    settings = Settings(
        _env_file=None,
        app_env="test",
        database_url="postgresql+asyncpg://agent:password@db.internal/agent",
        migration_database_url=(
            "postgresql+asyncpg://migrator:password@db.internal/agent"
        ),
        test_database_url=(
            "postgresql+asyncpg://agent_test:password@db.internal/agent_test"
        ),
        redis_url="redis://redis.internal:6379/0",
        object_store_endpoint="https://objects.internal.example.com",
        object_store_bucket="gtm-agent",
        object_store_region="us-west-2",
        object_store_access_key="object-access-key",
        object_store_secret_key="object-store-super-secret",
        feishu_app_id="cli_test_app",
        feishu_app_secret="feishu-super-secret",
        feishu_api_base_url="https://open.private-feishu.example.com",
        feishu_account_base_url="https://accounts.private-feishu.example.com",
        feishu_transport="websocket",
        feishu_security_mode="audit",
        feishu_encrypt_key=None,
        feishu_verification_token=None,
        report_token_active_key_id="key-2026-07",
        report_token_peppers={"key-2026-07": "report-pepper-super-secret"},
    )
    kwargs: dict[str, Any] = {
        "settings": settings,
        "readiness_checks": readiness_checks,
    }
    if readiness_timeout_seconds is not None:
        kwargs["readiness_timeout_seconds"] = readiness_timeout_seconds
    return create_app(**kwargs)


@pytest.mark.asyncio
async def test_liveness_does_not_call_external_dependencies() -> None:
    calls = 0

    async def count_call() -> None:
        nonlocal calls
        calls += 1

    app = _create_app(readiness_checks={"postgres": count_call, "redis": count_call})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert calls == 0


@pytest.mark.asyncio
async def test_readiness_reports_ready_when_all_dependencies_succeed() -> None:
    async def healthy() -> None:
        return None

    app = _create_app(readiness_checks={"postgres": healthy, "redis": healthy})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "dependencies": {"postgres": "ready", "redis": "ready"},
    }


@pytest.mark.asyncio
async def test_readiness_names_degraded_dependency_without_exposing_error() -> None:
    async def healthy() -> None:
        return None

    async def unavailable() -> None:
        raise RuntimeError("postgresql://user:top-secret@db.internal/agent")

    app = _create_app(readiness_checks={"postgres": unavailable, "redis": healthy})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {
        "status": "degraded",
        "dependencies": {"postgres": "unavailable", "redis": "ready"},
    }
    assert "top-secret" not in response.text


@pytest.mark.asyncio
async def test_readiness_fails_closed_when_checks_are_not_wired() -> None:
    app = _create_app()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {
        "status": "degraded",
        "dependencies": {"postgres": "not_configured", "redis": "not_configured"},
    }


@pytest.mark.asyncio
async def test_readiness_checks_dependencies_concurrently() -> None:
    started: set[str] = set()
    both_started = asyncio.Event()

    async def wait_for_peer(name: str) -> None:
        started.add(name)
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=0.1)

    async def postgres() -> None:
        await wait_for_peer("postgres")

    async def redis() -> None:
        await wait_for_peer("redis")

    app = _create_app(readiness_checks={"postgres": postgres, "redis": redis})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")

    assert response.status_code == 200
    assert started == {"postgres", "redis"}


@pytest.mark.asyncio
async def test_readiness_times_out_a_stalled_dependency() -> None:
    never_released = asyncio.Event()

    async def stalled() -> None:
        await never_released.wait()

    async def healthy() -> None:
        return None

    app = _create_app(
        readiness_checks={"postgres": stalled, "redis": healthy},
        readiness_timeout_seconds=0.01,
    )
    started_at = monotonic()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")

    assert monotonic() - started_at < 0.2
    assert response.status_code == 503
    assert response.json()["dependencies"] == {
        "postgres": "unavailable",
        "redis": "ready",
    }

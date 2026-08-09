from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from typing import Protocol

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.errors import malformed_connector_response
from app.connectors.feishu.transport import FeishuReadTransport
from app.identity.access_snapshot import PermissionTarget
from app.identity.contracts import AccessContext

type Sleep = Callable[[float], Awaitable[None]]
type MonotonicClock = Callable[[], float]


class PermissionRateLimiter(Protocol):
    async def acquire(self, tenant_key: str) -> None: ...


class MinimumIntervalRateLimiter:
    """Process-local pacing; deployment must share an equivalent tenant/app limiter."""

    def __init__(
        self,
        *,
        max_calls_per_minute: int = 100,
        clock: MonotonicClock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if max_calls_per_minute < 1:
            raise ValueError("max_calls_per_minute must be positive")
        self._minimum_interval = 60.0 / max_calls_per_minute
        if not math.isfinite(self._minimum_interval):
            raise ValueError("permission rate limit must be finite")
        self._clock = clock
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._next_allowed_at = 0.0

    async def acquire(self, tenant_key: str) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key is required")
        async with self._lock:
            now = self._clock()
            delay = max(0.0, self._next_allowed_at - now)
            if delay:
                await self._sleep(delay)
                now = self._clock()
            self._next_allowed_at = max(now, self._next_allowed_at) + self._minimum_interval


class PostgresPermissionRateLimiter:
    """Serialize permission attempts per tenant across worker processes."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        max_calls_per_minute: int = 100,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if max_calls_per_minute < 1:
            raise ValueError("max_calls_per_minute must be positive")
        self._minimum_interval = 60.0 / max_calls_per_minute
        if not math.isfinite(self._minimum_interval):
            raise ValueError("permission rate limit must be finite")
        self._session_factory = session_factory
        self._sleep = sleep

    async def acquire(self, tenant_key: str) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key is required")
        lock_scope = f"feishu-permission-auth:{tenant_key}"
        async with self._session_factory() as session, session.begin():
            await session.execute(
                text(
                    "SELECT pg_advisory_xact_lock("
                    "hashtextextended(CAST(:lock_scope AS text), 0))"
                ),
                {"lock_scope": lock_scope},
            )
            await self._sleep(self._minimum_interval)


class FeishuCurrentUserPermissionChecker:
    def __init__(
        self,
        transport: FeishuReadTransport,
        *,
        rate_limiter: PermissionRateLimiter,
    ) -> None:
        self._transport = transport
        self._rate_limiter = rate_limiter

    async def check_view(
        self,
        target: PermissionTarget,
        access: AccessContext,
    ) -> bool:
        data = await self._transport.check_document_view_permission(
            access=access,
            connector_name=target.connector_name,
            token=target.token,
            file_type=target.file_type,
            before_attempt=lambda: self._rate_limiter.acquire(access.tenant_key),
        )
        auth_result = data.get("auth_result")
        if not isinstance(auth_result, bool):
            raise malformed_connector_response(
                target.connector_name,
                f"{target.file_type}://{target.token}",
            )
        return auth_result

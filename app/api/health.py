import asyncio
from collections.abc import Awaitable, Callable, Mapping

from fastapi import APIRouter, status
from fastapi.responses import JSONResponse

ReadinessCheck = Callable[[], Awaitable[None]]
REQUIRED_DEPENDENCIES = ("postgres", "redis")


def create_health_router(
    readiness_checks: Mapping[str, ReadinessCheck] | None = None,
    readiness_timeout_seconds: float = 2.0,
) -> APIRouter:
    router = APIRouter(prefix="/health", tags=["health"])
    configured_checks = dict(readiness_checks or {})

    @router.get("/live")
    async def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/ready")
    async def readiness() -> JSONResponse:
        async def probe(name: str) -> tuple[str, str]:
            check = configured_checks.get(name)
            if check is None:
                return name, "not_configured"
            try:
                await asyncio.wait_for(check(), timeout=readiness_timeout_seconds)
            except Exception:
                return name, "unavailable"
            return name, "ready"

        probe_results = await asyncio.gather(
            *(probe(name) for name in REQUIRED_DEPENDENCIES)
        )
        dependencies = dict(probe_results)

        is_ready = all(value == "ready" for value in dependencies.values())
        payload = {
            "status": "ready" if is_ready else "degraded",
            "dependencies": dependencies,
        }
        return JSONResponse(
            status_code=status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE,
            content=payload,
        )

    return router

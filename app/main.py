from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Protocol

from fastapi import FastAPI, Request, Response

from app.api.health import ReadinessCheck, create_health_router
from app.config import Settings


class FeishuWebhookHandler(Protocol):
    async def handle_webhook_request(
        self,
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, bytes]: ...


class FeishuChannelLifecycle(Protocol):
    async def connect(self) -> None: ...
    async def disconnect(self) -> None: ...
    async def handle_webhook_request(
        self,
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, bytes]: ...


def create_app(
    settings: Settings | None = None,
    readiness_checks: Mapping[str, ReadinessCheck] | None = None,
    readiness_timeout_seconds: float = 2.0,
    feishu_webhook: FeishuWebhookHandler | None = None,
    feishu_channel: FeishuChannelLifecycle | None = None,
) -> FastAPI:
    """Build the application without connecting to external systems at import time.

    Pass ``feishu_channel`` for WebSocket mode — ``connect()`` is called on startup
    and ``disconnect()`` on shutdown.  Pass ``feishu_webhook`` for HTTP callback mode.
    Both can coexist if the same adapter implements both protocols.
    """

    resolved_settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if feishu_channel is not None:
            await feishu_channel.connect()
        try:
            yield
        finally:
            if feishu_channel is not None:
                await feishu_channel.disconnect()

    application = FastAPI(
        title="GTM Research Agent",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.include_router(
        create_health_router(readiness_checks, readiness_timeout_seconds)
    )

    # Webhook endpoint — used when transport=webhook or as a fallback.
    if feishu_webhook is not None:

        @application.post("/integrations/feishu/events", include_in_schema=False)
        async def feishu_events(request: Request) -> Response:
            status_code, body = await feishu_webhook.handle_webhook_request(
                request.headers,
                await request.body(),
            )
            return Response(
                content=body,
                status_code=status_code,
                media_type="application/json",
            )

    return application

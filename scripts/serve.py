"""Production entry point: FastAPI + Feishu WebSocket channel.

Usage (from project root):
    rtk .venv/bin/python -m scripts.serve

The script wires together:
  - Settings (loaded from .env / environment variables)
  - FeishuChannelAdapter (WebSocket long-connection to Feishu)
  - A minimal InboundHandler stub that logs events (extend for real routing)
  - FastAPI via uvicorn
"""
from __future__ import annotations

import asyncio
import logging
import sys

import uvicorn

from app.channel.feishu import build_feishu_channel
from app.channel.contracts import InboundEvent
from app.config import Settings
from app.main import create_app

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s  %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("gtm_agent.serve")


class _LoggingInboundHandler:
    """Minimal handler that logs every inbound event.

    Replace with the real TaskRepository-backed handler once the full
    runtime composition (database, Celery, etc.) is wired in.
    """

    async def handle(self, event: InboundEvent) -> None:
        logger.info(
            "inbound event kind=%s tenant=%s",
            event.event_kind,
            event.tenant_key,
        )


def main() -> None:
    settings = Settings()

    if not settings.feishu_channel_enabled:
        logger.warning(
            "FEISHU_CHANNEL_ENABLED=false — starting in stub mode "
            "(no Feishu connection, only /healthz available)"
        )
        app = create_app(settings=settings)
        uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")  # noqa: S104
        return

    inbound_handler = _LoggingInboundHandler()
    channel = build_feishu_channel(settings, inbound_handler)  # type: ignore[arg-type]

    app = create_app(
        settings=settings,
        feishu_channel=channel,       # WebSocket: connect() on startup
        feishu_webhook=channel,       # Webhook fallback on /integrations/feishu/events
    )

    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")  # noqa: S104


if __name__ == "__main__":
    main()

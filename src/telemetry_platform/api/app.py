"""FastAPI application factory with lifespan management and safe error handling."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from telemetry_platform.api.broadcaster import TelemetryBroadcaster
from telemetry_platform.api.config import ApiConfig, load_api_config
from telemetry_platform.api.routers import (
    anomalies,
    health,
    sessions,
    telemetry,
    websocket,
)

logger = logging.getLogger(__name__)


def _is_db_error(exc: Exception) -> bool:
    mod = type(exc).__module__ or ""
    return mod.startswith("psycopg") or type(exc).__name__ in {
        "OperationalError",
        "InterfaceError",
        "DatabaseError",
    }


def create_app(
    config: ApiConfig | None = None,
    *,
    broadcaster: TelemetryBroadcaster | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application."""
    resolved_config = config or load_api_config()
    resolved_broadcaster = broadcaster or TelemetryBroadcaster(
        resolved_config.kafka,
        enabled=resolved_config.enable_websocket_kafka,
        client_queue_size=resolved_config.ws_client_queue_size,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        loop = asyncio.get_running_loop()
        resolved_broadcaster.start(loop)
        try:
            yield
        finally:
            resolved_broadcaster.stop()

    app = FastAPI(
        title="F1 Telemetry Intelligence API",
        version="0.1.0",
        description=(
            "Historical telemetry REST API backed by PostgreSQL and single-process "
            "WebSocket streaming backed by Kafka (`f1.telemetry.processed`)."
        ),
        lifespan=lifespan,
    )
    app.state.config = resolved_config
    app.state.broadcaster = resolved_broadcaster

    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(resolved_config.cors_origins),
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["*"],
    )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        if _is_db_error(exc):
            logger.error("Database error on %s: %s", request.url.path, exc)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"detail": "Database temporarily unavailable."},
            )
        logger.exception("Unhandled API error on %s", request.url.path)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"detail": "Internal server error."},
        )

    app.include_router(health.router)
    app.include_router(sessions.router)
    app.include_router(telemetry.router)
    app.include_router(anomalies.router)
    app.include_router(websocket.router)
    return app

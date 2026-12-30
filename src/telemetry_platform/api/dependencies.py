"""FastAPI dependency providers for configuration, PostgreSQL, and broadcaster."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from fastapi import Request

from telemetry_platform.api.broadcaster import TelemetryBroadcaster
from telemetry_platform.api.config import ApiConfig
from telemetry_platform.storage.postgres import connect_postgres


def get_api_config(request: Request) -> ApiConfig:
    return request.app.state.config


def get_broadcaster(request: Request) -> TelemetryBroadcaster:
    return request.app.state.broadcaster


def get_db_connection(request: Request) -> Generator[Any, None, None]:
    config: ApiConfig = request.app.state.config
    conn = connect_postgres(config.postgres)
    try:
        yield conn
    finally:
        conn.close()

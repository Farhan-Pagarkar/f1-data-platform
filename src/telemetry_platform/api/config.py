"""API configuration reusing existing PostgreSQL and Kafka config loaders."""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

from telemetry_platform.storage.postgres import PostgresConfig, load_postgres_config
from telemetry_platform.streaming.config import KafkaConfig, load_kafka_config

DEFAULT_API_HOST = "127.0.0.1"
DEFAULT_API_PORT = 8000
DEFAULT_CORS_ORIGINS: tuple[str, ...] = (
    "http://localhost:3000",
    "http://localhost:5173",
)
DEFAULT_API_KAFKA_GROUP_ID = "f1-telemetry-api-ws"
DEFAULT_WS_QUEUE_SIZE = 200


@dataclass(frozen=True)
class ApiConfig:
    """Runtime settings for the FastAPI service and in-memory WebSocket broadcaster."""

    host: str = DEFAULT_API_HOST
    port: int = DEFAULT_API_PORT
    cors_origins: tuple[str, ...] = DEFAULT_CORS_ORIGINS
    enable_websocket_kafka: bool = True
    ws_client_queue_size: int = DEFAULT_WS_QUEUE_SIZE
    postgres: PostgresConfig = PostgresConfig()
    kafka: KafkaConfig = KafkaConfig(group_id=DEFAULT_API_KAFKA_GROUP_ID)

    def __post_init__(self) -> None:
        if not self.host or not self.host.strip():
            raise ValueError("host must be a non-empty string")
        if self.port <= 0 or self.port > 65535:
            raise ValueError(f"port must be in 1..65535, got {self.port}")
        if self.ws_client_queue_size < 1:
            raise ValueError("ws_client_queue_size must be >= 1")
        if "*" in self.cors_origins:
            raise ValueError("Wildcard CORS origin '*' is not permitted.")


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes"}:
        return True
    if lowered in {"0", "false", "no"}:
        return False
    raise ValueError(f"Invalid boolean environment value: {value!r}")


def _parse_origins(raw: str | None) -> tuple[str, ...]:
    if not raw:
        return DEFAULT_CORS_ORIGINS
    origins = tuple(item.strip() for item in raw.split(",") if item.strip())
    return origins or DEFAULT_CORS_ORIGINS


def load_api_config(
    *,
    host: str | None = None,
    port: int | None = None,
    dotenv_path: str | None = None,
) -> ApiConfig:
    """Build ApiConfig from explicit overrides and environment variables."""
    load_dotenv(dotenv_path=dotenv_path)

    pg_config = load_postgres_config(dotenv_path=dotenv_path)
    api_group_id = os.getenv("KAFKA_API_GROUP_ID", DEFAULT_API_KAFKA_GROUP_ID)
    kafka_config = load_kafka_config(
        group_id=api_group_id,
        auto_offset_reset=os.getenv("KAFKA_API_AUTO_OFFSET_RESET", "latest"),
        dotenv_path=dotenv_path,
    )

    return ApiConfig(
        host=host or os.getenv("API_HOST", DEFAULT_API_HOST),
        port=port if port is not None else int(os.getenv("API_PORT", str(DEFAULT_API_PORT))),
        cors_origins=_parse_origins(os.getenv("API_CORS_ORIGINS")),
        enable_websocket_kafka=_parse_bool(os.getenv("API_ENABLE_WEBSOCKET_KAFKA"), True),
        ws_client_queue_size=int(os.getenv("API_WS_QUEUE_SIZE", str(DEFAULT_WS_QUEUE_SIZE))),
        postgres=pg_config,
        kafka=kafka_config,
    )

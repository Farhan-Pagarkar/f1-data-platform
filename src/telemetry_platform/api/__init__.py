"""FastAPI backend package for historical REST queries and WebSocket streaming."""

from telemetry_platform.api.app import create_app
from telemetry_platform.api.config import ApiConfig, load_api_config

__all__ = ["ApiConfig", "create_app", "load_api_config"]

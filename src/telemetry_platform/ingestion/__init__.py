"""Telemetry ingestion modules (OpenF1 and FastF1)."""

from telemetry_platform.ingestion.fastf1_client import (
    TelemetryIngestionError,
    extract_driver_telemetry,
    get_available_drivers,
    init_fastf1_cache,
    load_session,
)
from telemetry_platform.ingestion.openf1_client import (
    DriverExtractionResult,
    MultiDriverExtraction,
    extract_openf1_driver_telemetry,
    extract_openf1_session_telemetry,
    get_openf1_available_drivers,
    load_openf1_session,
)

__all__ = [
    "DriverExtractionResult",
    "MultiDriverExtraction",
    "TelemetryIngestionError",
    "extract_driver_telemetry",
    "extract_openf1_driver_telemetry",
    "extract_openf1_session_telemetry",
    "get_available_drivers",
    "get_openf1_available_drivers",
    "init_fastf1_cache",
    "load_openf1_session",
    "load_session",
]

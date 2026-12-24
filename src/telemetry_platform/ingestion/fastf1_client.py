"""Reusable FastF1 client for loading race sessions and extracting telemetry."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import fastf1
import pandas as pd

from telemetry_platform.config import SessionConfig

logger = logging.getLogger(__name__)


class TelemetryIngestionError(RuntimeError):
    """Raised when session or driver telemetry cannot be retrieved."""


def init_fastf1_cache(cache_dir: Path | str) -> Path:
    """Create the cache directory if needed and enable FastF1 local caching."""
    resolved = Path(cache_dir).expanduser()
    resolved.mkdir(parents=True, exist_ok=True)
    fastf1.Cache.enable_cache(str(resolved))
    logger.info("FastF1 cache enabled at %s", resolved)
    return resolved


def load_session(config: SessionConfig, *, load_weather: bool = False, load_messages: bool = False) -> Any:
    """Retrieve and load a FastF1 session for the requested season, event, and session type."""
    init_fastf1_cache(config.cache_dir)

    logger.info(
        "Requesting FastF1 session: season=%s event=%r session=%s",
        config.season,
        config.event,
        config.session_type,
    )
    try:
        session = fastf1.get_session(config.season, config.event, config.session_type)
        session.load(
            laps=True,
            telemetry=True,
            weather=load_weather,
            messages=load_messages,
        )
    except Exception as exc:
        raise TelemetryIngestionError(
            f"Failed to load session ({config.season} {config.event} {config.session_type}): {exc}"
        ) from exc

    logger.info("Loaded session: %s", getattr(session, "name", config.session_type))
    return session


def get_available_drivers(session: Any) -> list[str]:
    """Return sorted unique driver abbreviations (or numbers if missing) available in the session."""
    drivers: set[str] = set()

    results = getattr(session, "results", None)
    if isinstance(results, pd.DataFrame) and not results.empty:
        if "Abbreviation" in results.columns:
            for value in results["Abbreviation"].dropna():
                code = str(value).strip().upper()
                if code:
                    drivers.add(code)

    if not drivers:
        laps = getattr(session, "laps", None)
        if isinstance(laps, pd.DataFrame) and not laps.empty and "Driver" in laps.columns:
            for value in laps["Driver"].dropna():
                code = str(value).strip().upper()
                if code:
                    drivers.add(code)

    if not drivers:
        raw_drivers = getattr(session, "drivers", None) or []
        for value in raw_drivers:
            code = str(value).strip().upper()
            if code:
                drivers.add(code)

    return sorted(drivers)


def extract_driver_telemetry(session: Any, driver: str) -> pd.DataFrame:
    """Extract raw merged telemetry for a single driver across all available session laps.

    Returns a plain pandas DataFrame so downstream modules stay decoupled from FastF1 objects.
    """
    target_driver = driver.strip().upper()
    if not target_driver:
        raise ValueError("driver must be a non-empty string")

    available = get_available_drivers(session)
    if available and target_driver not in available:
        raise TelemetryIngestionError(
            f"Driver '{target_driver}' not found in session. Available drivers: {available}"
        )

    laps = getattr(session, "laps", None)
    if laps is None or (isinstance(laps, pd.DataFrame) and laps.empty):
        raise TelemetryIngestionError("Session contains no lap data.")

    if hasattr(laps, "pick_drivers"):
        driver_laps = laps.pick_drivers(target_driver)
    else:
        raise TelemetryIngestionError("Session laps object does not support pick_drivers().")

    if driver_laps is None or driver_laps.empty:
        raise TelemetryIngestionError(f"No laps found for driver '{target_driver}'.")

    logger.info(
        "Extracting telemetry for driver %s (%d laps)",
        target_driver,
        len(driver_laps),
    )
    try:
        telemetry = driver_laps.get_telemetry()
    except Exception as exc:
        raise TelemetryIngestionError(
            f"Failed to retrieve telemetry for driver '{target_driver}': {exc}"
        ) from exc

    if telemetry is None or telemetry.empty:
        logger.warning("Telemetry DataFrame is empty for driver '%s'.", target_driver)
        return pd.DataFrame()

    return pd.DataFrame(telemetry.copy())

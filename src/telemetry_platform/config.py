"""Session and ingestion configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_SEASON = 2024
DEFAULT_EVENT = "Bahrain Grand Prix"
DEFAULT_SESSION = "R"
DEFAULT_DRIVER = "VER"
DEFAULT_SOURCE = "openf1"
SUPPORTED_SOURCES = ("openf1", "fastf1")
DEFAULT_CACHE_DIR = Path(".fastf1_cache")
DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_PROCESSED_DIR = Path("data/processed")

# FastF1 provides high-frequency car telemetry starting from the 2018 season.
MIN_TELEMETRY_SEASON = 2018


@dataclass(frozen=True)
class SessionConfig:
    """Configuration for retrieving and storing a single driver's session telemetry."""

    season: int = DEFAULT_SEASON
    event: str = DEFAULT_EVENT
    session_type: str = DEFAULT_SESSION
    driver: str = DEFAULT_DRIVER
    source: str = DEFAULT_SOURCE
    cache_dir: Path = DEFAULT_CACHE_DIR
    raw_dir: Path = DEFAULT_RAW_DIR
    processed_dir: Path = DEFAULT_PROCESSED_DIR

    def __post_init__(self) -> None:
        if not isinstance(self.season, int) or isinstance(self.season, bool):
            raise ValueError(f"season must be an integer, got {type(self.season).__name__}")
        if self.season < MIN_TELEMETRY_SEASON:
            raise ValueError(
                f"season must be >= {MIN_TELEMETRY_SEASON} for FastF1 telemetry, got {self.season}"
            )

        cleaned_event = self.event.strip() if isinstance(self.event, str) else ""
        if not cleaned_event:
            raise ValueError("event must be a non-empty string")

        cleaned_session = (
            self.session_type.strip().upper() if isinstance(self.session_type, str) else ""
        )
        if not cleaned_session:
            raise ValueError("session_type must be a non-empty string")

        cleaned_driver = self.driver.strip().upper() if isinstance(self.driver, str) else ""
        if not cleaned_driver:
            raise ValueError("driver must be a non-empty string")

        cleaned_source = self.source.strip().lower() if isinstance(self.source, str) else ""
        if cleaned_source not in SUPPORTED_SOURCES:
            raise ValueError(
                f"source must be one of {SUPPORTED_SOURCES}, got {self.source!r}"
            )

        object.__setattr__(self, "event", cleaned_event)
        object.__setattr__(self, "session_type", cleaned_session)
        object.__setattr__(self, "driver", cleaned_driver)
        object.__setattr__(self, "source", cleaned_source)
        object.__setattr__(self, "cache_dir", Path(self.cache_dir))
        object.__setattr__(self, "raw_dir", Path(self.raw_dir))
        object.__setattr__(self, "processed_dir", Path(self.processed_dir))

    def to_metadata(self) -> dict[str, str]:
        """Return string-valued metadata identifying the extracted dataset."""
        return {
            "season": str(self.season),
            "event": self.event,
            "session": self.session_type,
            "driver": self.driver,
            "source": self.source,
        }


def load_session_config(
    *,
    season: int | None = None,
    event: str | None = None,
    session_type: str | None = None,
    driver: str | None = None,
    source: str | None = None,
    cache_dir: str | Path | None = None,
    raw_dir: str | Path | None = None,
    processed_dir: str | Path | None = None,
    dotenv_path: str | Path | None = None,
) -> SessionConfig:
    """Build a SessionConfig from explicit args, environment variables (.env), and defaults."""
    load_dotenv(dotenv_path=dotenv_path)

    raw_season = season if season is not None else os.getenv("F1_SEASON")
    resolved_season = int(raw_season) if raw_season is not None else DEFAULT_SEASON

    resolved_event = event if event is not None else os.getenv("F1_EVENT", DEFAULT_EVENT)
    resolved_session = (
        session_type if session_type is not None else os.getenv("F1_SESSION", DEFAULT_SESSION)
    )
    resolved_driver = driver if driver is not None else os.getenv("F1_DRIVER", DEFAULT_DRIVER)
    resolved_source = source if source is not None else os.getenv("F1_SOURCE", DEFAULT_SOURCE)
    resolved_cache = (
        Path(cache_dir)
        if cache_dir is not None
        else Path(os.getenv("F1_CACHE_DIR", str(DEFAULT_CACHE_DIR)))
    )
    resolved_raw = (
        Path(raw_dir)
        if raw_dir is not None
        else Path(os.getenv("F1_RAW_DIR", str(DEFAULT_RAW_DIR)))
    )
    resolved_processed = (
        Path(processed_dir)
        if processed_dir is not None
        else Path(os.getenv("F1_PROCESSED_DIR", str(DEFAULT_PROCESSED_DIR)))
    )

    return SessionConfig(
        season=resolved_season,
        event=resolved_event,
        session_type=resolved_session,
        driver=resolved_driver,
        source=resolved_source,
        cache_dir=resolved_cache,
        raw_dir=resolved_raw,
        processed_dir=resolved_processed,
    )

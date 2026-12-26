"""Parquet persistence for raw and processed telemetry with embedded metadata."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from telemetry_platform.processing.normalization import SCHEMA_VERSION

logger = logging.getLogger(__name__)

METADATA_KEY = b"telemetry_platform_metadata"


def _slugify(value: str) -> str:
    """Convert arbitrary text to a portable, lowercase filename token."""
    slug = re.sub(r"[^a-zA-Z0-9]+", "-", str(value).strip().lower()).strip("-")
    return slug or "unknown"


def build_session_artifact_prefix(season: int, event: str, session_type: str) -> str:
    """Build a deterministic session-level filename prefix."""
    return f"{season}_{_slugify(event)}_{_slugify(session_type)}"


def build_raw_filename(season: int, event: str, session_type: str, driver: str) -> str:
    """Build a deterministic raw Parquet filename from session and driver identifiers."""
    return f"{build_session_artifact_prefix(season, event, session_type)}_{_slugify(driver)}.parquet"


def build_processed_telemetry_filename(season: int, event: str, session_type: str) -> str:
    """Build a deterministic processed session telemetry Parquet filename."""
    return f"{build_session_artifact_prefix(season, event, session_type)}_telemetry.parquet"


def build_drivers_filename(season: int, event: str, session_type: str) -> str:
    """Build a deterministic processed driver metadata Parquet filename."""
    return f"{build_session_artifact_prefix(season, event, session_type)}_drivers.parquet"


def _write_parquet_with_metadata(
    df: pd.DataFrame,
    output_path: Path,
    metadata: dict[str, Any],
) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    enriched_meta = {
        **{k: str(v) for k, v in metadata.items()},
        "row_count": str(len(df)),
        "column_count": str(len(df.columns)),
        "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    table = pa.Table.from_pandas(df, preserve_index=False)
    existing_meta = dict(table.schema.metadata or {})
    existing_meta[METADATA_KEY] = json.dumps(enriched_meta, sort_keys=True).encode("utf-8")
    table = table.replace_schema_metadata(existing_meta)

    pq.write_table(table, output_path, compression="snappy")
    return output_path


def read_parquet_with_metadata(path: Path | str) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read a Parquet file along with its embedded platform metadata dictionary."""
    parquet_path = Path(path)
    if not parquet_path.exists():
        raise FileNotFoundError(f"Telemetry Parquet file not found: {parquet_path}")

    table = pq.read_table(parquet_path)
    raw_meta = (table.schema.metadata or {}).get(METADATA_KEY)
    metadata: dict[str, Any] = json.loads(raw_meta.decode("utf-8")) if raw_meta else {}
    df = table.to_pandas()
    return df, metadata


def save_raw_telemetry(
    df: pd.DataFrame,
    output_dir: Path | str,
    metadata: dict[str, Any],
    filename: str | None = None,
) -> Path:
    """Persist a raw telemetry DataFrame to Parquet without transforming its values.

    Session metadata (season, event, session, driver, extraction timestamp, row count)
    is embedded inside the Parquet file's schema metadata.
    """
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")
    if df.empty:
        raise ValueError("Cannot persist an empty telemetry DataFrame.")

    required_meta = ("season", "event", "session", "driver")
    missing_meta = [key for key in required_meta if key not in metadata or str(metadata[key]) == ""]
    if missing_meta:
        raise ValueError(f"Missing required metadata fields: {missing_meta}")

    resolved_name = filename or build_raw_filename(
        season=int(metadata["season"]),
        event=str(metadata["event"]),
        session_type=str(metadata["session"]),
        driver=str(metadata["driver"]),
    )
    output_path = Path(output_dir) / resolved_name
    _write_parquet_with_metadata(df, output_path, metadata)
    logger.info(
        "Saved raw telemetry (%d rows, %d cols) to %s",
        len(df),
        len(df.columns),
        output_path,
    )
    return output_path


def read_raw_telemetry(path: Path | str) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read a raw telemetry Parquet file along with its embedded platform metadata."""
    return read_parquet_with_metadata(path)


def save_processed_telemetry(
    df: pd.DataFrame,
    output_dir: Path | str,
    metadata: dict[str, Any],
    *,
    filename: str | None = None,
    schema_version: str = SCHEMA_VERSION,
) -> Path:
    """Persist canonical session-level telemetry to Parquet with schema metadata."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")
    if df.empty:
        raise ValueError("Cannot persist an empty processed telemetry DataFrame.")

    required_meta = ("season", "event", "session", "source")
    missing_meta = [key for key in required_meta if key not in metadata or str(metadata[key]) == ""]
    if missing_meta:
        raise ValueError(f"Missing required metadata fields: {missing_meta}")

    resolved_name = filename or build_processed_telemetry_filename(
        season=int(metadata["season"]),
        event=str(metadata["event"]),
        session_type=str(metadata["session"]),
    )
    output_path = Path(output_dir) / resolved_name
    enriched = {
        **metadata,
        "dataset_type": "processed_telemetry",
        "schema_version": schema_version,
    }
    _write_parquet_with_metadata(df, output_path, enriched)
    logger.info(
        "Saved processed telemetry (%d rows, %d cols) to %s",
        len(df),
        len(df.columns),
        output_path,
    )
    return output_path


def save_drivers_metadata(
    df: pd.DataFrame,
    output_dir: Path | str,
    metadata: dict[str, Any],
    *,
    filename: str | None = None,
    schema_version: str = SCHEMA_VERSION,
) -> Path:
    """Persist normalized session driver metadata to a separate Parquet file."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")
    if df.empty:
        raise ValueError("Cannot persist an empty drivers metadata DataFrame.")

    required_meta = ("season", "event", "session", "source")
    missing_meta = [key for key in required_meta if key not in metadata or str(metadata[key]) == ""]
    if missing_meta:
        raise ValueError(f"Missing required metadata fields: {missing_meta}")

    resolved_name = filename or build_drivers_filename(
        season=int(metadata["season"]),
        event=str(metadata["event"]),
        session_type=str(metadata["session"]),
    )
    output_path = Path(output_dir) / resolved_name
    enriched = {
        **metadata,
        "dataset_type": "drivers_metadata",
        "schema_version": schema_version,
    }
    _write_parquet_with_metadata(df, output_path, enriched)
    logger.info(
        "Saved driver metadata (%d rows, %d cols) to %s",
        len(df),
        len(df.columns),
        output_path,
    )
    return output_path

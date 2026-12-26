"""Canonical schema normalization for OpenF1 and FastF1 telemetry."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import pandas as pd

SCHEMA_VERSION = "1.0.0"

CANONICAL_TELEMETRY_COLUMNS: tuple[str, ...] = (
    "timestamp",
    "session_key",
    "meeting_key",
    "driver_number",
    "speed_kph",
    "rpm",
    "gear",
    "throttle_pct",
    "brake_pressed",
    "drs_status",
    "source",
)

DRIVER_METADATA_COLUMNS: tuple[str, ...] = (
    "driver_number",
    "full_name",
    "name_acronym",
    "team_name",
    "team_colour",
    "session_key",
    "meeting_key",
)

_OPENF1_COLUMN_MAP: dict[str, str] = {
    "timestamp": "date",
    "session_key": "session_key",
    "meeting_key": "meeting_key",
    "driver_number": "driver_number",
    "speed_kph": "speed",
    "rpm": "rpm",
    "gear": "n_gear",
    "throttle_pct": "throttle",
    "brake_pressed": "brake",
    "drs_status": "drs",
}

_FASTF1_COLUMN_MAP: dict[str, str] = {
    "timestamp": "Date",
    "session_key": "SessionKey",
    "meeting_key": "MeetingKey",
    "driver_number": "DriverNumber",
    "speed_kph": "Speed",
    "rpm": "RPM",
    "gear": "nGear",
    "throttle_pct": "Throttle",
    "brake_pressed": "Brake",
    "drs_status": "DRS",
}


def _empty_canonical_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "timestamp": pd.Series(dtype="datetime64[ns, UTC]"),
            "session_key": pd.Series(dtype="Int64"),
            "meeting_key": pd.Series(dtype="Int64"),
            "driver_number": pd.Series(dtype="Int64"),
            "speed_kph": pd.Series(dtype="Float64"),
            "rpm": pd.Series(dtype="Int64"),
            "gear": pd.Series(dtype="Int64"),
            "throttle_pct": pd.Series(dtype="Float64"),
            "brake_pressed": pd.Series(dtype="boolean"),
            "drs_status": pd.Series(dtype="Int64"),
            "source": pd.Series(dtype="string"),
        }
    )


def _to_utc_timestamp(series: pd.Series | None, index: pd.Index) -> pd.Series:
    if series is None:
        return pd.Series(pd.NaT, index=index, dtype="datetime64[ns, UTC]")
    # FastF1 timestamps are often naive UTC; ISO-8601 strings from OpenF1 carry +00:00.
    parsed = pd.to_datetime(series, format="ISO8601", utc=True, errors="coerce")
    if isinstance(parsed.dtype, pd.DatetimeTZDtype):
        return parsed.dt.as_unit("ns")
    return parsed.astype("datetime64[ns, UTC]")


def _to_nullable_int(series: pd.Series | None, index: pd.Index, fallback: int | None = None) -> pd.Series:
    if series is None:
        return pd.Series([fallback] * len(index), index=index, dtype="Int64")

    numeric = pd.to_numeric(series, errors="coerce")
    # Preserve non-integer values as nulls rather than silently rounding invalid data.
    non_null = numeric.dropna()
    if not non_null.empty and not ((non_null % 1) == 0).all():
        numeric = numeric.where(numeric.isna() | ((numeric % 1) == 0))
    result = numeric.astype("Int64")
    if fallback is not None:
        result = result.fillna(fallback)
    return result


def _to_nullable_float(series: pd.Series | None, index: pd.Index) -> pd.Series:
    if series is None:
        return pd.Series([pd.NA] * len(index), index=index, dtype="Float64")
    return pd.to_numeric(series, errors="coerce").astype("Float64")


def _to_nullable_brake(series: pd.Series | None, index: pd.Index) -> pd.Series:
    """Convert OpenF1 numeric brake (0/100) or FastF1 boolean Brake to nullable boolean."""
    if series is None:
        return pd.Series([pd.NA] * len(index), index=index, dtype="boolean")

    if pd.api.types.is_bool_dtype(series):
        return series.astype("boolean")

    values: list[bool | Any] = []
    for raw in series:
        if pd.isna(raw):
            values.append(pd.NA)
        elif isinstance(raw, bool):
            values.append(raw)
        elif isinstance(raw, (int, float)):
            values.append(bool(raw > 0))
        elif isinstance(raw, str):
            lowered = raw.strip().lower()
            if lowered in {"true", "1"}:
                values.append(True)
            elif lowered in {"false", "0"}:
                values.append(False)
            else:
                try:
                    values.append(float(lowered) > 0)
                except ValueError:
                    values.append(pd.NA)
        else:
            values.append(pd.NA)
    return pd.Series(values, index=index, dtype="boolean")


def _normalize_with_mapping(
    df: pd.DataFrame,
    source: str,
    column_map: dict[str, str],
    *,
    session_key: int | None = None,
    meeting_key: int | None = None,
    driver_number: int | None = None,
) -> pd.DataFrame:
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")
    if df.empty:
        return _empty_canonical_frame()

    index = df.index
    def _col(canonical: str) -> pd.Series | None:
        raw_name = column_map[canonical]
        return df[raw_name] if raw_name in df.columns else None

    normalized = pd.DataFrame(
        {
            "timestamp": _to_utc_timestamp(_col("timestamp"), index),
            "session_key": _to_nullable_int(_col("session_key"), index, fallback=session_key),
            "meeting_key": _to_nullable_int(_col("meeting_key"), index, fallback=meeting_key),
            "driver_number": _to_nullable_int(_col("driver_number"), index, fallback=driver_number),
            "speed_kph": _to_nullable_float(_col("speed_kph"), index),
            "rpm": _to_nullable_int(_col("rpm"), index),
            "gear": _to_nullable_int(_col("gear"), index),
            "throttle_pct": _to_nullable_float(_col("throttle_pct"), index),
            "brake_pressed": _to_nullable_brake(_col("brake_pressed"), index),
            # Keep raw DRS codes intact instead of collapsing them to a boolean.
            "drs_status": _to_nullable_int(_col("drs_status"), index),
            "source": pd.Series([source] * len(index), index=index, dtype="string"),
        },
        index=index,
    )
    return normalized.loc[:, list(CANONICAL_TELEMETRY_COLUMNS)].reset_index(drop=True)


def normalize_openf1_telemetry(
    df: pd.DataFrame,
    *,
    session_key: int | None = None,
    meeting_key: int | None = None,
    driver_number: int | None = None,
) -> pd.DataFrame:
    """Normalize raw OpenF1 car_data into the canonical schema without mutating df."""
    return _normalize_with_mapping(
        df,
        source="openf1",
        column_map=_OPENF1_COLUMN_MAP,
        session_key=session_key,
        meeting_key=meeting_key,
        driver_number=driver_number,
    )


def normalize_fastf1_telemetry(
    df: pd.DataFrame,
    *,
    session_key: int | None = None,
    meeting_key: int | None = None,
    driver_number: int | None = None,
) -> pd.DataFrame:
    """Normalize raw FastF1 telemetry into the canonical schema without mutating df."""
    return _normalize_with_mapping(
        df,
        source="fastf1",
        column_map=_FASTF1_COLUMN_MAP,
        session_key=session_key,
        meeting_key=meeting_key,
        driver_number=driver_number,
    )


def normalize_telemetry(
    df: pd.DataFrame,
    source: str,
    *,
    session_key: int | None = None,
    meeting_key: int | None = None,
    driver_number: int | None = None,
) -> pd.DataFrame:
    """Dispatch normalization based on source name ('openf1' or 'fastf1')."""
    normalized_source = source.strip().lower()
    if normalized_source == "openf1":
        return normalize_openf1_telemetry(
            df,
            session_key=session_key,
            meeting_key=meeting_key,
            driver_number=driver_number,
        )
    if normalized_source == "fastf1":
        return normalize_fastf1_telemetry(
            df,
            session_key=session_key,
            meeting_key=meeting_key,
            driver_number=driver_number,
        )
    raise ValueError(f"Unsupported telemetry source for normalization: {source!r}")


def normalize_driver_metadata(
    drivers: Iterable[dict[str, Any]] | pd.DataFrame,
    *,
    session_key: int | None = None,
    meeting_key: int | None = None,
) -> pd.DataFrame:
    """Normalize session driver records into a standalone metadata DataFrame."""
    raw_df = drivers.copy() if isinstance(drivers, pd.DataFrame) else pd.DataFrame(list(drivers))
    if raw_df.empty:
        return pd.DataFrame(
            {
                "driver_number": pd.Series(dtype="Int64"),
                "full_name": pd.Series(dtype="string"),
                "name_acronym": pd.Series(dtype="string"),
                "team_name": pd.Series(dtype="string"),
                "team_colour": pd.Series(dtype="string"),
                "session_key": pd.Series(dtype="Int64"),
                "meeting_key": pd.Series(dtype="Int64"),
            }
        )

    index = raw_df.index

    def _str_col(name: str, *, upper: bool = False) -> pd.Series:
        if name not in raw_df.columns:
            return pd.Series([pd.NA] * len(index), index=index, dtype="string")
        series = raw_df[name].astype("string").str.strip()
        series = series.where(series != "", pd.NA)
        if upper:
            series = series.str.upper()
        return series

    result = pd.DataFrame(
        {
            "driver_number": _to_nullable_int(
                raw_df["driver_number"] if "driver_number" in raw_df.columns else None,
                index,
            ),
            "full_name": _str_col("full_name"),
            "name_acronym": _str_col("name_acronym", upper=True),
            "team_name": _str_col("team_name"),
            "team_colour": _str_col("team_colour", upper=True),
            "session_key": _to_nullable_int(
                raw_df["session_key"] if "session_key" in raw_df.columns else None,
                index,
                fallback=session_key,
            ),
            "meeting_key": _to_nullable_int(
                raw_df["meeting_key"] if "meeting_key" in raw_df.columns else None,
                index,
                fallback=meeting_key,
            ),
        },
        index=index,
    )

    result = result.dropna(subset=["driver_number"])
    result = result.drop_duplicates(subset=["driver_number"], keep="first")
    return result.sort_values("driver_number", kind="mergesort").reset_index(drop=True)

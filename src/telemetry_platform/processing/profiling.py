"""Non-destructive validation and profiling for F1 telemetry DataFrames."""

from __future__ import annotations

from typing import Any

import pandas as pd

EXPECTED_TELEMETRY_COLUMNS: tuple[str, ...] = (
    "Speed",
    "RPM",
    "nGear",
    "Throttle",
    "Brake",
    "DRS",
    "Date",
    "Distance",
)

# Map canonical FastF1 column names to equivalent raw names from OpenF1.
COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    "Speed": ("Speed", "speed"),
    "RPM": ("RPM", "rpm"),
    "nGear": ("nGear", "n_gear"),
    "Throttle": ("Throttle", "throttle"),
    "Brake": ("Brake", "brake"),
    "DRS": ("DRS", "drs"),
    "Date": ("Date", "date"),
    "Distance": ("Distance", "distance"),
}

TIMESTAMP_CANDIDATES: tuple[str, ...] = ("Date", "date", "SessionTime", "Time")


def _resolve_column(present_columns: list[str], canonical_name: str) -> str | None:
    """Return the actual column name in df matching canonical_name or its known aliases."""
    aliases = COLUMN_ALIASES.get(canonical_name, (canonical_name,))
    for candidate in aliases:
        if candidate in present_columns:
            return candidate
    return None


def validate_telemetry_dataframe(
    df: pd.DataFrame,
    expected_columns: tuple[str, ...] = EXPECTED_TELEMETRY_COLUMNS,
) -> dict[str, Any]:
    """Validate structure and column availability without modifying the DataFrame."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")

    present_columns = list(df.columns)
    available_expected: list[str] = []
    missing_expected: list[str] = []
    matched_column_map: dict[str, str] = {}

    for canonical in expected_columns:
        actual = _resolve_column(present_columns, canonical)
        if actual is not None:
            available_expected.append(canonical)
            matched_column_map[canonical] = actual
        else:
            missing_expected.append(canonical)

    is_empty = bool(df.empty)

    return {
        "is_valid": (not is_empty) and (len(missing_expected) == 0),
        "is_empty": is_empty,
        "row_count": int(len(df)),
        "column_count": int(len(present_columns)),
        "available_expected_columns": available_expected,
        "missing_expected_columns": missing_expected,
        "matched_column_map": matched_column_map,
    }


def _analyze_timestamp_column(series: pd.Series) -> dict[str, Any]:
    """Compute range, monotonicity, duplicate count, and estimated sampling rate.

    ISO-8601 string timestamps (e.g., from OpenF1) are parsed on a temporary copy only.
    """
    non_null = series.dropna()
    if non_null.empty:
        return {
            "non_null_count": 0,
            "start": None,
            "end": None,
            "duration_seconds": None,
            "is_monotonic_increasing": False,
            "duplicate_count": 0,
            "median_delta_ms": None,
            "estimated_hz": None,
            "p95_delta_ms": None,
            "max_delta_ms": None,
        }

    parseable = non_null
    if not (
        pd.api.types.is_datetime64_any_dtype(non_null)
        or pd.api.types.is_timedelta64_dtype(non_null)
    ):
        try:
            parseable = pd.to_datetime(non_null, format="ISO8601", utc=True)
        except (ValueError, TypeError):
            parseable = non_null

    is_monotonic = bool(parseable.is_monotonic_increasing)
    duplicate_count = int(parseable.duplicated().sum())

    if pd.api.types.is_datetime64_any_dtype(parseable) or pd.api.types.is_timedelta64_dtype(
        parseable
    ):
        diffs = parseable.diff().dropna()
        positive_ms = diffs.dt.total_seconds() * 1000.0
        positive_ms = positive_ms[positive_ms > 0]
        duration_seconds = float((parseable.iloc[-1] - parseable.iloc[0]).total_seconds())
    else:
        positive_ms = pd.Series(dtype="float64")
        duration_seconds = None

    median_ms: float | None = None
    estimated_hz: float | None = None
    p95_ms: float | None = None
    max_ms: float | None = None

    if not positive_ms.empty:
        median_ms = round(float(positive_ms.median()), 3)
        p95_ms = round(float(positive_ms.quantile(0.95)), 3)
        max_ms = round(float(positive_ms.max()), 3)
        if median_ms > 0:
            estimated_hz = round(1000.0 / median_ms, 2)

    return {
        "non_null_count": int(len(non_null)),
        "start": str(non_null.iloc[0]),
        "end": str(non_null.iloc[-1]),
        "duration_seconds": round(duration_seconds, 3) if duration_seconds is not None else None,
        "is_monotonic_increasing": is_monotonic,
        "duplicate_count": duplicate_count,
        "median_delta_ms": median_ms,
        "estimated_hz": estimated_hz,
        "p95_delta_ms": p95_ms,
        "max_delta_ms": max_ms,
    }


def _summarize_key_column(series: pd.Series) -> dict[str, Any]:
    """Summarize numeric, boolean, or timestamp telemetry columns safely."""
    non_null = series.dropna()
    summary: dict[str, Any] = {"dtype": str(series.dtype), "non_null": int(len(non_null))}
    if non_null.empty:
        return summary

    if pd.api.types.is_bool_dtype(non_null):
        true_count = int(non_null.sum())
        summary["true_count"] = true_count
        summary["false_count"] = int(len(non_null) - true_count)
        summary["true_pct"] = round(100.0 * true_count / len(non_null), 2)
    elif pd.api.types.is_numeric_dtype(non_null):
        summary["min"] = round(float(non_null.min()), 3)
        summary["median"] = round(float(non_null.median()), 3)
        summary["mean"] = round(float(non_null.mean()), 3)
        summary["max"] = round(float(non_null.max()), 3)
    elif pd.api.types.is_datetime64_any_dtype(non_null) or pd.api.types.is_timedelta64_dtype(
        non_null
    ):
        summary["min"] = str(non_null.min())
        summary["max"] = str(non_null.max())
    else:
        summary["min"] = str(non_null.iloc[0])
        summary["max"] = str(non_null.iloc[-1])

    return summary


def profile_telemetry(
    df: pd.DataFrame,
    metadata: dict[str, Any] | None = None,
    expected_columns: tuple[str, ...] = EXPECTED_TELEMETRY_COLUMNS,
) -> dict[str, Any]:
    """Generate a structured profiling report dictionary without altering df."""
    validation = validate_telemetry_dataframe(df, expected_columns=expected_columns)
    row_count = validation["row_count"]
    matched_actual_names = set(validation["matched_column_map"].values())

    columns_profile: list[dict[str, Any]] = []
    for col in df.columns:
        missing_count = int(df[col].isna().sum())
        missing_pct = round((100.0 * missing_count / row_count), 2) if row_count else 0.0
        columns_profile.append(
            {
                "name": str(col),
                "dtype": str(df[col].dtype),
                "missing_count": missing_count,
                "missing_pct": missing_pct,
                "in_expected_set": col in matched_actual_names,
            }
        )

    duplicate_full_rows = int(df.duplicated().sum()) if row_count else 0

    timestamp_profile: dict[str, dict[str, Any]] = {}
    for ts_col in TIMESTAMP_CANDIDATES:
        if ts_col in df.columns:
            timestamp_profile[ts_col] = _analyze_timestamp_column(df[ts_col])

    key_column_stats: dict[str, dict[str, Any]] = {}
    for canonical in expected_columns:
        actual = validation["matched_column_map"].get(canonical)
        if actual is not None:
            key_column_stats[actual] = _summarize_key_column(df[actual])

    return {
        "metadata": dict(metadata) if metadata else {},
        "validation": validation,
        "row_count": row_count,
        "column_count": validation["column_count"],
        "duplicate_full_rows": duplicate_full_rows,
        "columns": columns_profile,
        "timestamps": timestamp_profile,
        "key_column_stats": key_column_stats,
    }


def format_profiling_report(profile: dict[str, Any]) -> str:
    """Format a telemetry profile dictionary as a readable Markdown report."""
    meta = profile.get("metadata", {})
    validation = profile.get("validation", {})

    lines: list[str] = [
        "# Telemetry Profiling Report",
        "",
        "## Dataset Metadata",
        "",
    ]

    if meta:
        for key, value in meta.items():
            lines.append(f"- **{key}**: `{value}`")
    else:
        lines.append("- *(no metadata provided)*")

    lines.extend(
        [
            "",
            "## Summary",
            "",
            f"- **Total rows**: `{profile['row_count']:,}`",
            f"- **Total columns**: `{profile['column_count']}`",
            f"- **Exact duplicate rows**: `{profile['duplicate_full_rows']:,}`",
            f"- **Empty dataset**: `{validation.get('is_empty', False)}`",
            f"- **Expected columns missing**: `{validation.get('missing_expected_columns', [])}`",
            "",
            "## Schema and Missing Values",
            "",
            "| Column | Dtype | Missing | Missing % | Key Column |",
            "| --- | --- | ---: | ---: | :---: |",
        ]
    )

    for col in profile["columns"]:
        key_flag = "Yes" if col["in_expected_set"] else "No"
        lines.append(
            f"| `{col['name']}` | `{col['dtype']}` | {col['missing_count']:,} | "
            f"{col['missing_pct']:.2f}% | {key_flag} |"
        )

    lines.extend(["", "## Timestamp and Sampling Frequency", ""])
    timestamps = profile.get("timestamps", {})
    if not timestamps:
        lines.append("No timestamp columns (`Date`, `date`, `SessionTime`, `Time`) found.")
    else:
        lines.extend(
            [
                "| Column | Start | End | Duration (s) | Monotonic | Duplicates | Median Δ (ms) | Est. Hz | P95 Δ (ms) | Max Δ (ms) |",
                "| --- | --- | --- | ---: | :---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for name, info in timestamps.items():
            lines.append(
                f"| `{name}` | `{info['start']}` | `{info['end']}` | "
                f"{info['duration_seconds']} | {info['is_monotonic_increasing']} | "
                f"{info['duplicate_count']:,} | {info['median_delta_ms']} | "
                f"{info['estimated_hz']} | {info['p95_delta_ms']} | {info['max_delta_ms']} |"
            )

    lines.extend(["", "## Key Telemetry Column Statistics", ""])
    stats = profile.get("key_column_stats", {})
    if not stats:
        lines.append("No expected telemetry columns were present.")
    else:
        for col_name, info in stats.items():
            details = ", ".join(f"{k}={v}" for k, v in info.items())
            lines.append(f"- **`{col_name}`**: {details}")

    lines.append("")
    return "\n".join(lines)

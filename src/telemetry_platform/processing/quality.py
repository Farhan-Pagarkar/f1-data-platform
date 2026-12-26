"""Data quality validation and reporting for canonical telemetry DataFrames."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pandas as pd

from telemetry_platform.processing.normalization import (
    CANONICAL_TELEMETRY_COLUMNS,
    SCHEMA_VERSION,
)

MIN_GEAR = 0
MAX_GEAR = 8
MIN_THROTTLE_PCT = 0.0
MAX_THROTTLE_PCT = 100.0


def _is_utc_datetime_dtype(dtype: Any) -> bool:
    if not isinstance(dtype, pd.DatetimeTZDtype):
        return False
    return str(dtype.tz).upper() == "UTC"


def _check_driver_ordering(df: pd.DataFrame) -> tuple[int, list[int]]:
    """Count rows where timestamp decreases relative to the previous row for the same driver."""
    if "timestamp" not in df.columns or df["timestamp"].isna().all():
        return 0, []

    group_col = "driver_number" if "driver_number" in df.columns else None
    out_of_order_count = 0
    affected_drivers: list[int] = []

    if group_col is None:
        non_null = df["timestamp"].dropna()
        if len(non_null) > 1:
            out_of_order_count = int((non_null.diff() < pd.Timedelta(0)).sum())
        return out_of_order_count, affected_drivers

    for driver_num, group in df.groupby(group_col, dropna=False, sort=True):
        non_null = group["timestamp"].dropna()
        if len(non_null) <= 1:
            continue
        regressions = int((non_null.diff() < pd.Timedelta(0)).sum())
        if regressions > 0:
            out_of_order_count += regressions
            if not pd.isna(driver_num):
                affected_drivers.append(int(driver_num))

    return out_of_order_count, affected_drivers


def validate_canonical_telemetry(
    df: pd.DataFrame,
    *,
    metadata: dict[str, Any] | None = None,
    extraction_results: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Validate canonical telemetry without modifying or dropping any rows."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}")

    errors: list[str] = []
    warnings: list[str] = []

    row_count = int(len(df))
    missing_columns = [col for col in CANONICAL_TELEMETRY_COLUMNS if col not in df.columns]
    if missing_columns:
        errors.append(f"Missing required canonical columns: {missing_columns}")

    if row_count == 0:
        errors.append("Telemetry dataset is empty.")

    missing_values: dict[str, dict[str, Any]] = {}
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        pct = round(100.0 * null_count / row_count, 2) if row_count else 0.0
        missing_values[str(col)] = {"count": null_count, "pct": pct}
        if null_count > 0 and col in CANONICAL_TELEMETRY_COLUMNS:
            warnings.append(f"Column '{col}' has {null_count:,} missing values ({pct:.2f}%).")

    timestamp_valid = True
    timestamp_is_utc = False
    invalid_timestamp_count = 0
    coverage: dict[str, str | None] = {"start": None, "end": None}
    if "timestamp" in df.columns:
        timestamp_is_utc = _is_utc_datetime_dtype(df["timestamp"].dtype)
        if not timestamp_is_utc:
            timestamp_valid = False
            errors.append(
                f"Column 'timestamp' must be timezone-aware UTC datetime, got {df['timestamp'].dtype}."
            )
        invalid_timestamp_count = int(df["timestamp"].isna().sum())
        if invalid_timestamp_count > 0:
            timestamp_valid = False
            errors.append(f"Column 'timestamp' contains {invalid_timestamp_count:,} invalid/null values.")
        non_null_ts = df["timestamp"].dropna()
        if not non_null_ts.empty:
            coverage = {
                "start": str(non_null_ts.min()),
                "end": str(non_null_ts.max()),
            }

    natural_key_cols = [c for c in ("session_key", "driver_number", "timestamp") if c in df.columns]
    duplicate_key_count = 0
    if row_count > 0 and "timestamp" in natural_key_cols and "driver_number" in natural_key_cols:
        duplicate_key_count = int(df.duplicated(subset=natural_key_cols).sum())
        if duplicate_key_count > 0:
            warnings.append(
                f"Found {duplicate_key_count:,} duplicate natural keys on {natural_key_cols}."
            )

    out_of_order_count, out_of_order_drivers = _check_driver_ordering(df)
    if out_of_order_count > 0:
        warnings.append(
            f"Found {out_of_order_count:,} out-of-order timestamps across drivers {out_of_order_drivers}."
        )

    invalid_values: dict[str, int] = {
        "negative_speed": 0,
        "negative_rpm": 0,
        "out_of_range_gear": 0,
        "out_of_range_throttle": 0,
        "invalid_brake_values": 0,
    }

    if "speed_kph" in df.columns:
        speed_num = pd.to_numeric(df["speed_kph"], errors="coerce")
        invalid_values["negative_speed"] = int((speed_num < 0).sum())
        if invalid_values["negative_speed"] > 0:
            errors.append(f"Found {invalid_values['negative_speed']:,} negative speed_kph values.")

    if "rpm" in df.columns:
        rpm_num = pd.to_numeric(df["rpm"], errors="coerce")
        invalid_values["negative_rpm"] = int((rpm_num < 0).sum())
        if invalid_values["negative_rpm"] > 0:
            errors.append(f"Found {invalid_values['negative_rpm']:,} negative rpm values.")

    if "gear" in df.columns:
        gear_num = pd.to_numeric(df["gear"], errors="coerce")
        invalid_values["out_of_range_gear"] = int(
            ((gear_num < MIN_GEAR) | (gear_num > MAX_GEAR)).sum()
        )
        if invalid_values["out_of_range_gear"] > 0:
            warnings.append(
                f"Found {invalid_values['out_of_range_gear']:,} gear values outside "
                f"[{MIN_GEAR}, {MAX_GEAR}]."
            )

    if "throttle_pct" in df.columns:
        throttle_num = pd.to_numeric(df["throttle_pct"], errors="coerce")
        invalid_values["out_of_range_throttle"] = int(
            ((throttle_num < MIN_THROTTLE_PCT) | (throttle_num > MAX_THROTTLE_PCT)).sum()
        )
        if invalid_values["out_of_range_throttle"] > 0:
            warnings.append(
                f"Found {invalid_values['out_of_range_throttle']:,} throttle_pct values outside "
                f"[{MIN_THROTTLE_PCT:g}, {MAX_THROTTLE_PCT:g}]."
            )

    if "brake_pressed" in df.columns:
        dtype = df["brake_pressed"].dtype
        if not (isinstance(dtype, pd.BooleanDtype) or pd.api.types.is_bool_dtype(dtype)):
            non_null = df["brake_pressed"].dropna()
            bad_count = int(sum(not isinstance(val, bool) for val in non_null))
            invalid_values["invalid_brake_values"] = bad_count or len(non_null)
            errors.append(
                f"Column 'brake_pressed' must be boolean or nullable boolean, got {dtype}."
            )

    records_per_driver: dict[str, dict[str, Any]] = {}
    if row_count > 0 and "driver_number" in df.columns:
        for driver_num, group in df.groupby("driver_number", dropna=False, sort=True):
            key = "null" if pd.isna(driver_num) else str(int(driver_num))
            entry: dict[str, Any] = {"row_count": int(len(group))}
            if "timestamp" in group.columns and not group["timestamp"].dropna().empty:
                ts = group["timestamp"].dropna()
                entry["start"] = str(ts.min())
                entry["end"] = str(ts.max())
            else:
                entry["start"] = None
                entry["end"] = None
            records_per_driver[key] = entry

    incomplete_extractions: list[dict[str, Any]] = []
    if extraction_results:
        for item in extraction_results:
            status = item.get("status")
            if status == "failed":
                incomplete_extractions.append(dict(item))
                errors.append(
                    f"Driver #{item.get('driver_number')} ({item.get('name_acronym')}) "
                    f"extraction failed: {item.get('error')}"
                )
            elif status == "empty":
                incomplete_extractions.append(dict(item))
                warnings.append(
                    f"Driver #{item.get('driver_number')} ({item.get('name_acronym')}) "
                    "returned empty telemetry."
                )

    if errors:
        overall_status = "failed"
    elif warnings:
        overall_status = "passed_with_warnings"
    else:
        overall_status = "passed"

    return {
        "schema_version": SCHEMA_VERSION,
        "status": overall_status,
        "metadata": dict(metadata) if metadata else {},
        "total_records": row_count,
        "driver_count": len(records_per_driver),
        "missing_required_columns": missing_columns,
        "timestamp_valid": timestamp_valid,
        "timestamp_is_utc": timestamp_is_utc,
        "invalid_timestamp_count": invalid_timestamp_count,
        "timestamp_coverage": coverage,
        "natural_key_columns": natural_key_cols,
        "duplicate_natural_keys": duplicate_key_count,
        "out_of_order_timestamps": out_of_order_count,
        "out_of_order_drivers": out_of_order_drivers,
        "missing_values": missing_values,
        "invalid_values": invalid_values,
        "records_per_driver": records_per_driver,
        "extraction_results": [dict(r) for r in extraction_results] if extraction_results else [],
        "incomplete_extractions": incomplete_extractions,
        "errors": errors,
        "warnings": warnings,
    }


def format_quality_report(report: dict[str, Any]) -> str:
    """Render a canonical data quality report dictionary as Markdown."""
    lines: list[str] = [
        "# Telemetry Data Quality Report",
        "",
        "## Summary",
        "",
        f"- **Status**: `{report['status']}`",
        f"- **Schema version**: `{report['schema_version']}`",
        f"- **Total records**: `{report['total_records']:,}`",
        f"- **Drivers in dataset**: `{report['driver_count']}`",
        f"- **Duplicate natural keys**: `{report['duplicate_natural_keys']:,}` "
        f"({report['natural_key_columns']})",
        f"- **Out-of-order timestamps**: `{report['out_of_order_timestamps']:,}`",
        f"- **Timestamp coverage (UTC)**: `{report['timestamp_coverage']['start']}` to "
        f"`{report['timestamp_coverage']['end']}`",
    ]

    meta = report.get("metadata", {})
    if meta:
        lines.extend(["", "## Metadata", ""])
        for key, value in meta.items():
            lines.append(f"- **{key}**: `{value}`")

    lines.extend(["", "## Errors", ""])
    if report["errors"]:
        for msg in report["errors"]:
            lines.append(f"- {msg}")
    else:
        lines.append("- None")

    lines.extend(["", "## Warnings", ""])
    if report["warnings"]:
        for msg in report["warnings"]:
            lines.append(f"- {msg}")
    else:
        lines.append("- None")

    lines.extend(
        [
            "",
            "## Invalid Values",
            "",
            "| Check | Count |",
            "| --- | ---: |",
        ]
    )
    for check_name, count in report["invalid_values"].items():
        lines.append(f"| `{check_name}` | {count:,} |")

    lines.extend(
        [
            "",
            "## Missing Values",
            "",
            "| Column | Missing | Missing % |",
            "| --- | ---: | ---: |",
        ]
    )
    for col_name, info in report["missing_values"].items():
        lines.append(f"| `{col_name}` | {info['count']:,} | {info['pct']:.2f}% |")

    lines.extend(
        [
            "",
            "## Records per Driver",
            "",
            "| Driver # | Rows | Start (UTC) | End (UTC) |",
            "| ---: | ---: | --- | --- |",
        ]
    )
    for driver_num, info in report["records_per_driver"].items():
        lines.append(
            f"| {driver_num} | {info['row_count']:,} | `{info['start']}` | `{info['end']}` |"
        )

    extractions = report.get("extraction_results", [])
    if extractions:
        lines.extend(
            [
                "",
                "## Extraction Results",
                "",
                "| Driver # | Acronym | Status | Rows | From Cache | Error |",
                "| ---: | --- | --- | ---: | :---: | --- |",
            ]
        )
        for item in extractions:
            error_text = item.get("error") or ""
            lines.append(
                f"| {item.get('driver_number')} | {item.get('name_acronym') or ''} | "
                f"`{item.get('status')}` | {int(item.get('row_count', 0)):,} | "
                f"{bool(item.get('from_cache', False))} | {error_text} |"
            )

    lines.append("")
    return "\n".join(lines)

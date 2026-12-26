"""Unit tests for canonical telemetry data quality validation."""

import pandas as pd

from telemetry_platform.processing import (
    format_quality_report,
    validate_canonical_telemetry,
)


def _valid_canonical_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                [
                    "2024-03-02T15:00:00Z",
                    "2024-03-02T15:00:00.250Z",
                    "2024-03-02T15:00:00Z",
                ],
                utc=True,
                format="ISO8601",
            ).as_unit("ns"),
            "session_key": pd.Series([9472, 9472, 9472], dtype="Int64"),
            "meeting_key": pd.Series([1229, 1229, 1229], dtype="Int64"),
            "driver_number": pd.Series([1, 1, 16], dtype="Int64"),
            "speed_kph": pd.Series([200.0, 215.0, 198.0], dtype="Float64"),
            "rpm": pd.Series([10500, 11000, 10400], dtype="Int64"),
            "gear": pd.Series([5, 6, 5], dtype="Int64"),
            "throttle_pct": pd.Series([90.0, 100.0, 88.0], dtype="Float64"),
            "brake_pressed": pd.Series([False, False, True], dtype="boolean"),
            "drs_status": pd.Series([0, 12, 0], dtype="Int64"),
            "source": pd.Series(["openf1", "openf1", "openf1"], dtype="string"),
        }
    )


def test_quality_passes_clean_canonical_dataframe() -> None:
    df = _valid_canonical_df()
    report = validate_canonical_telemetry(df, metadata={"session_key": "9472"})

    assert report["status"] == "passed"
    assert report["errors"] == []
    assert report["warnings"] == []
    assert report["total_records"] == 3
    assert report["driver_count"] == 2
    assert report["duplicate_natural_keys"] == 0
    assert report["out_of_order_timestamps"] == 0

    rendered = format_quality_report(report)
    assert "# Telemetry Data Quality Report" in rendered
    assert "`passed`" in rendered


def test_quality_detects_duplicates_ordering_and_range_issues_without_dropping() -> None:
    df = _valid_canonical_df()
    df.loc[1, "timestamp"] = df.loc[0, "timestamp"]
    df.loc[1, "speed_kph"] = -5.0
    df.loc[1, "rpm"] = -100
    df.loc[1, "gear"] = 9
    df.loc[1, "throttle_pct"] = 104.0

    # Add an earlier timestamp for driver 1 to trigger ordering warning.
    extra = df.iloc[[0]].copy()
    extra.loc[:, "timestamp"] = pd.Timestamp("2024-03-02T14:59:59Z").as_unit("ns")
    extra.loc[:, "speed_kph"] = 120.0
    combined = pd.concat([df, extra], ignore_index=True)

    report = validate_canonical_telemetry(combined)

    assert report["status"] == "failed"
    assert report["total_records"] == 4
    assert report["duplicate_natural_keys"] == 1
    assert report["out_of_order_timestamps"] == 1
    assert report["out_of_order_drivers"] == [1]
    assert report["invalid_values"]["negative_speed"] == 1
    assert report["invalid_values"]["negative_rpm"] == 1
    assert report["invalid_values"]["out_of_range_gear"] == 1
    assert report["invalid_values"]["out_of_range_throttle"] == 1
    assert len(report["errors"]) >= 2
    assert len(report["warnings"]) >= 4


def test_quality_flags_missing_columns_non_utc_and_extraction_failures() -> None:
    df = _valid_canonical_df().drop(columns=["drs_status"])
    df["timestamp"] = df["timestamp"].dt.tz_convert(None)
    df["brake_pressed"] = ["yes", "no", "yes"]

    extractions = [
        {"driver_number": 1, "name_acronym": "VER", "status": "ok", "row_count": 2, "from_cache": True},
        {"driver_number": 44, "name_acronym": "HAM", "status": "empty", "row_count": 0, "from_cache": False},
        {
            "driver_number": 16,
            "name_acronym": "LEC",
            "status": "failed",
            "row_count": 0,
            "error": "timeout",
            "from_cache": False,
        },
    ]

    report = validate_canonical_telemetry(df, extraction_results=extractions)

    assert report["status"] == "failed"
    assert "drs_status" in report["missing_required_columns"]
    assert report["timestamp_is_utc"] is False
    assert report["invalid_values"]["invalid_brake_values"] == 3
    assert len(report["incomplete_extractions"]) == 2
    assert any("LEC" in msg for msg in report["errors"])
    assert any("HAM" in msg for msg in report["warnings"])

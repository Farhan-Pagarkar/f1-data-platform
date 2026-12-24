"""Tests for telemetry DataFrame validation and profiling."""

import pandas as pd
import pytest

from telemetry_platform.processing import (
    EXPECTED_TELEMETRY_COLUMNS,
    format_profiling_report,
    profile_telemetry,
    validate_telemetry_dataframe,
)


def _sample_telemetry_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Date": pd.date_range("2024-03-02 15:00:00", periods=5, freq="250ms"),
            "SessionTime": pd.to_timedelta([0, 250, 500, 750, 1000], unit="ms"),
            "Speed": [200.0, 210.0, 220.0, 230.0, 240.0],
            "RPM": [10500, 10800, 11000, 11200, 11400],
            "nGear": [5, 5, 6, 6, 6],
            "Throttle": [100.0, 100.0, 100.0, 95.0, 100.0],
            "Brake": [False, False, False, False, False],
            "DRS": [0, 0, 12, 12, 12],
            "Distance": [0.0, 14.0, 29.0, 45.0, 62.0],
        }
    )


def test_validate_complete_dataframe() -> None:
    df = _sample_telemetry_df()
    result = validate_telemetry_dataframe(df)
    assert result["is_valid"] is True
    assert result["is_empty"] is False
    assert result["row_count"] == 5
    assert result["missing_expected_columns"] == []
    assert set(result["available_expected_columns"]) == set(EXPECTED_TELEMETRY_COLUMNS)


def test_validate_missing_columns() -> None:
    df = _sample_telemetry_df().drop(columns=["Distance", "DRS"])
    result = validate_telemetry_dataframe(df)
    assert result["is_valid"] is False
    assert result["missing_expected_columns"] == ["DRS", "Distance"]


def test_validate_empty_dataframe() -> None:
    empty_df = pd.DataFrame(columns=list(EXPECTED_TELEMETRY_COLUMNS))
    result = validate_telemetry_dataframe(empty_df)
    assert result["is_valid"] is False
    assert result["is_empty"] is True
    assert result["row_count"] == 0


def test_validate_rejects_non_dataframe() -> None:
    with pytest.raises(TypeError):
        validate_telemetry_dataframe({"Speed": [100]})  # type: ignore[arg-type]


def test_profile_telemetry_estimates_frequency_and_formats_report() -> None:
    df = _sample_telemetry_df()
    profile = profile_telemetry(df, metadata={"season": "2024", "driver": "VER"})

    assert profile["row_count"] == 5
    assert profile["duplicate_full_rows"] == 0
    assert profile["timestamps"]["Date"]["estimated_hz"] == 4.0
    assert profile["timestamps"]["Date"]["is_monotonic_increasing"] is True
    assert profile["key_column_stats"]["Speed"]["max"] == 240.0
    assert profile["key_column_stats"]["Brake"]["true_count"] == 0

    report = format_profiling_report(profile)
    assert "# Telemetry Profiling Report" in report
    assert "`Speed`" in report
    assert "4.0" in report


def test_profile_openf1_snake_case_columns_and_iso_timestamps() -> None:
    df = pd.DataFrame(
        {
            "date": [
                "2024-03-02T15:00:00.000000+00:00",
                "2024-03-02T15:00:00.250000+00:00",
                "2024-03-02T15:00:00.500000+00:00",
            ],
            "speed": [200, 210, 220],
            "rpm": [10500, 10800, 11000],
            "n_gear": [5, 5, 6],
            "throttle": [100, 100, 95],
            "brake": [0, 0, 0],
            "drs": [0, 0, 12],
        }
    )

    profile = profile_telemetry(df, metadata={"source": "openf1"})
    assert profile["validation"]["missing_expected_columns"] == ["Distance"]
    assert profile["timestamps"]["date"]["estimated_hz"] == 4.0
    assert profile["timestamps"]["date"]["is_monotonic_increasing"] is True
    assert profile["key_column_stats"]["speed"]["max"] == 220.0
    # Verify original column names remain untouched.
    assert "speed" in df.columns
    assert "Speed" not in df.columns

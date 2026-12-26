"""Unit tests for canonical telemetry and driver metadata normalization."""

import pandas as pd
import pytest

from telemetry_platform.processing import (
    CANONICAL_TELEMETRY_COLUMNS,
    DRIVER_METADATA_COLUMNS,
    normalize_driver_metadata,
    normalize_fastf1_telemetry,
    normalize_openf1_telemetry,
    normalize_telemetry,
)


def test_normalize_openf1_telemetry_maps_types_and_preserves_input() -> None:
    raw = pd.DataFrame(
        {
            "date": [
                "2024-03-02T15:00:00.068000+00:00",
                "2024-03-02T15:00:00.308000+00:00",
            ],
            "session_key": [9472, 9472],
            "meeting_key": [1229, 1229],
            "driver_number": [1, 1],
            "speed": [0, 310],
            "rpm": [9871, 11800],
            "n_gear": [1, 8],
            "throttle": [19, 100],
            "brake": [0, 100],
            "drs": [1, 12],
        }
    )
    original_columns = list(raw.columns)

    result = normalize_openf1_telemetry(raw)

    assert list(result.columns) == list(CANONICAL_TELEMETRY_COLUMNS)
    assert list(raw.columns) == original_columns
    assert str(result["timestamp"].dtype) == "datetime64[ns, UTC]"
    assert result["brake_pressed"].tolist() == [False, True]
    assert str(result["brake_pressed"].dtype) == "boolean"
    assert result["drs_status"].tolist() == [1, 12]
    assert result["speed_kph"].tolist() == [0.0, 310.0]
    assert result["throttle_pct"].tolist() == [19.0, 100.0]
    assert result["source"].tolist() == ["openf1", "openf1"]


def test_normalize_fastf1_telemetry_handles_naive_utc_and_missing_keys() -> None:
    raw = pd.DataFrame(
        {
            "Date": pd.to_datetime(["2024-03-02 15:00:00.100", "2024-03-02 15:00:00.350"]),
            "Speed": [250.5, 265.2],
            "RPM": [11100.0, 11400.0],
            "nGear": [6, 7],
            "Throttle": [98.5, 100.0],
            "Brake": [False, True],
            "DRS": [10, 14],
        }
    )

    result = normalize_fastf1_telemetry(raw, session_key=9472, meeting_key=1229, driver_number=1)

    assert list(result.columns) == list(CANONICAL_TELEMETRY_COLUMNS)
    assert str(result["timestamp"].dtype) == "datetime64[ns, UTC]"
    assert result["session_key"].tolist() == [9472, 9472]
    assert result["meeting_key"].tolist() == [1229, 1229]
    assert result["driver_number"].tolist() == [1, 1]
    assert result["brake_pressed"].tolist() == [False, True]
    assert result["drs_status"].tolist() == [10, 14]
    assert result["source"].tolist() == ["fastf1", "fastf1"]
    assert "Date" in raw.columns


def test_normalize_handles_missing_optional_columns_and_null_brake() -> None:
    raw = pd.DataFrame(
        {
            "date": ["2024-03-02T15:00:00+00:00", "2024-03-02T15:00:00.250+00:00"],
            "speed": [200, 205],
            "brake": [0, None],
        }
    )

    result = normalize_telemetry(raw, "openf1", driver_number=44)

    assert result["driver_number"].tolist() == [44, 44]
    assert pd.isna(result.loc[0, "rpm"])
    assert pd.isna(result.loc[0, "gear"])
    assert pd.isna(result.loc[0, "drs_status"])
    assert result.loc[0, "brake_pressed"] is False or result.loc[0, "brake_pressed"] == False
    assert pd.isna(result.loc[1, "brake_pressed"])


def test_normalize_empty_dataframe_returns_canonical_empty_frame() -> None:
    result = normalize_openf1_telemetry(pd.DataFrame())
    assert result.empty
    assert list(result.columns) == list(CANONICAL_TELEMETRY_COLUMNS)
    assert str(result["timestamp"].dtype) == "datetime64[ns, UTC]"


def test_normalize_rejects_unknown_source() -> None:
    with pytest.raises(ValueError, match="Unsupported telemetry source"):
        normalize_telemetry(pd.DataFrame(), "unknown")


def test_normalize_driver_metadata_deduplicates_and_handles_optional_fields() -> None:
    drivers = [
        {"driver_number": 16, "full_name": "Charles Leclerc", "name_acronym": "lec"},
        {
            "driver_number": 1,
            "full_name": "Max VERSTAPPEN",
            "name_acronym": "ver",
            "team_name": "Red Bull Racing",
            "team_colour": "3671c6",
            "session_key": 9472,
            "meeting_key": 1229,
        },
        {"driver_number": 1, "full_name": "Duplicate VER", "name_acronym": "VER"},
    ]

    result = normalize_driver_metadata(drivers, session_key=9472, meeting_key=1229)

    assert list(result.columns) == list(DRIVER_METADATA_COLUMNS)
    assert result["driver_number"].tolist() == [1, 16]
    assert result.loc[0, "name_acronym"] == "VER"
    assert result.loc[0, "team_colour"] == "3671C6"
    assert result.loc[1, "name_acronym"] == "LEC"
    assert pd.isna(result.loc[1, "team_name"])
    assert result.loc[1, "session_key"] == 9472

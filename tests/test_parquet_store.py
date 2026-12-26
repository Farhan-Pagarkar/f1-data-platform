"""Tests for raw Parquet persistence and embedded metadata."""

from pathlib import Path

import pandas as pd
import pytest

from telemetry_platform.storage import (
    build_drivers_filename,
    build_processed_telemetry_filename,
    build_raw_filename,
    read_parquet_with_metadata,
    read_raw_telemetry,
    save_drivers_metadata,
    save_processed_telemetry,
    save_raw_telemetry,
)


def _sample_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Date": pd.date_range("2024-03-02 15:00:00", periods=3, freq="250ms"),
            "SessionTime": pd.to_timedelta([0, 250, 500], unit="ms"),
            "Speed": [180.5, 195.0, 210.2],
            "RPM": [10000, 10500, 11000],
            "nGear": [4, 5, 5],
            "Throttle": [90.0, 100.0, 100.0],
            "Brake": [False, False, False],
            "DRS": [0, 0, 10],
            "Distance": [0.0, 13.0, 27.5],
        }
    )


def test_build_raw_filename_slugifies_event() -> None:
    name = build_raw_filename(2024, "Bahrain Grand Prix", "R", "VER")
    assert name == "2024_bahrain-grand-prix_r_ver.parquet"


def test_save_and_read_raw_telemetry_round_trip(tmp_path: Path) -> None:
    df = _sample_df()
    meta = {
        "season": "2024",
        "event": "Bahrain Grand Prix",
        "session": "R",
        "driver": "VER",
    }

    output_path = save_raw_telemetry(df, tmp_path, meta)
    assert output_path.exists()
    assert output_path.name == "2024_bahrain-grand-prix_r_ver.parquet"

    loaded_df, loaded_meta = read_raw_telemetry(output_path)
    pd.testing.assert_frame_equal(loaded_df, df, check_freq=False)
    assert loaded_meta["season"] == "2024"
    assert loaded_meta["event"] == "Bahrain Grand Prix"
    assert loaded_meta["session"] == "R"
    assert loaded_meta["driver"] == "VER"
    assert loaded_meta["row_count"] == "3"
    assert "extracted_at_utc" in loaded_meta


def test_save_raw_telemetry_rejects_empty_dataframe(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="empty"):
        save_raw_telemetry(
            pd.DataFrame(),
            tmp_path,
            {"season": "2024", "event": "Bahrain", "session": "R", "driver": "VER"},
        )


def test_save_raw_telemetry_rejects_missing_metadata(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Missing required metadata"):
        save_raw_telemetry(_sample_df(), tmp_path, {"season": "2024"})


def test_processed_telemetry_and_drivers_round_trip(tmp_path: Path) -> None:
    telemetry_df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(["2024-03-02T15:00:00Z"], utc=True).as_unit("ns"),
            "session_key": pd.Series([9472], dtype="Int64"),
            "meeting_key": pd.Series([1229], dtype="Int64"),
            "driver_number": pd.Series([1], dtype="Int64"),
            "speed_kph": pd.Series([300.0], dtype="Float64"),
            "rpm": pd.Series([11500], dtype="Int64"),
            "gear": pd.Series([8], dtype="Int64"),
            "throttle_pct": pd.Series([100.0], dtype="Float64"),
            "brake_pressed": pd.Series([False], dtype="boolean"),
            "drs_status": pd.Series([12], dtype="Int64"),
            "source": pd.Series(["openf1"], dtype="string"),
        }
    )
    drivers_df = pd.DataFrame(
        {
            "driver_number": pd.Series([1], dtype="Int64"),
            "full_name": pd.Series(["Max VERSTAPPEN"], dtype="string"),
            "name_acronym": pd.Series(["VER"], dtype="string"),
            "team_name": pd.Series(["Red Bull Racing"], dtype="string"),
            "team_colour": pd.Series(["3671C6"], dtype="string"),
            "session_key": pd.Series([9472], dtype="Int64"),
            "meeting_key": pd.Series([1229], dtype="Int64"),
        }
    )
    meta = {
        "season": "2024",
        "event": "Bahrain Grand Prix",
        "session": "R",
        "source": "openf1",
        "session_key": "9472",
        "meeting_key": "1229",
    }

    assert build_processed_telemetry_filename(2024, "Bahrain Grand Prix", "R") == (
        "2024_bahrain-grand-prix_r_telemetry.parquet"
    )
    assert build_drivers_filename(2024, "Bahrain Grand Prix", "R") == (
        "2024_bahrain-grand-prix_r_drivers.parquet"
    )

    t_path = save_processed_telemetry(telemetry_df, tmp_path, meta)
    d_path = save_drivers_metadata(drivers_df, tmp_path, meta)

    loaded_t, meta_t = read_parquet_with_metadata(t_path)
    loaded_d, meta_d = read_parquet_with_metadata(d_path)

    pd.testing.assert_frame_equal(loaded_t, telemetry_df)
    pd.testing.assert_frame_equal(loaded_d, drivers_df)
    assert meta_t["dataset_type"] == "processed_telemetry"
    assert meta_t["schema_version"] == "1.0.0"
    assert meta_t["row_count"] == "1"
    assert meta_d["dataset_type"] == "drivers_metadata"
    assert meta_d["session_key"] == "9472"

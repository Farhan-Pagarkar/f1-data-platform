"""Tests for raw Parquet persistence and embedded metadata."""

from pathlib import Path

import pandas as pd
import pytest

from telemetry_platform.storage import (
    build_raw_filename,
    read_raw_telemetry,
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

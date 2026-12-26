"""Unit tests for CLI argument handling and workflow exit codes."""

from pathlib import Path

import pandas as pd
import pytest

from telemetry_platform import cli
from telemetry_platform.ingestion.openf1_client import (
    DriverExtractionResult,
    MultiDriverExtraction,
)


def test_cli_rejects_conflicting_driver_and_all_drivers() -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["--driver", "VER", "--all-drivers"])
    assert exc_info.value.code == 2


def test_cli_all_drivers_rejects_fastf1(tmp_path: Path) -> None:
    code = cli.main(
        [
            "--source",
            "fastf1",
            "--all-drivers",
            "--processed-dir",
            str(tmp_path),
        ]
    )
    assert code == 2


def test_cli_single_driver_workflow_remains_compatible(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    raw_df = pd.DataFrame(
        {
            "date": ["2024-03-02T15:00:00+00:00"],
            "speed": [250],
            "rpm": [11000],
            "n_gear": [6],
            "throttle": [100],
            "brake": [0],
            "drs": [1],
        }
    )

    monkeypatch.setattr(cli, "load_openf1_session", lambda cfg: {"drivers": []})
    monkeypatch.setattr(cli, "get_openf1_available_drivers", lambda sess: ["VER"])
    monkeypatch.setattr(cli, "extract_openf1_driver_telemetry", lambda sess, drv: raw_df)

    raw_dir = tmp_path / "raw"
    report_path = tmp_path / "report.md"
    code = cli.main(
        [
            "--source",
            "openf1",
            "--season",
            "2024",
            "--event",
            "Bahrain Grand Prix",
            "--session",
            "R",
            "--driver",
            "VER",
            "--raw-dir",
            str(raw_dir),
            "--report-path",
            str(report_path),
        ]
    )

    assert code == 0
    assert (raw_dir / "2024_bahrain-grand-prix_r_ver.parquet").exists()
    assert report_path.exists()


def test_cli_all_drivers_returns_nonzero_on_partial_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    bundle = {
        "session": {"session_key": 9472},
        "meeting": {"meeting_key": 1229},
        "drivers": [
            {"driver_number": 1, "name_acronym": "VER", "full_name": "Max Verstappen"},
            {"driver_number": 16, "name_acronym": "LEC", "full_name": "Charles Leclerc"},
        ],
    }
    extraction = MultiDriverExtraction(
        session_bundle=bundle,
        drivers=bundle["drivers"],
        telemetry_by_driver={
            1: pd.DataFrame(
                {
                    "date": ["2024-03-02T15:00:00+00:00"],
                    "session_key": [9472],
                    "meeting_key": [1229],
                    "driver_number": [1],
                    "speed": [250],
                    "rpm": [11000],
                    "n_gear": [6],
                    "throttle": [100],
                    "brake": [0],
                    "drs": [12],
                }
            )
        },
        results=[
            DriverExtractionResult(1, "VER", "Max Verstappen", "ok", 1),
            DriverExtractionResult(16, "LEC", "Charles Leclerc", "failed", 0, error="500"),
        ],
    )

    monkeypatch.setattr(cli, "load_openf1_session", lambda cfg: bundle)
    monkeypatch.setattr(cli, "extract_openf1_session_telemetry", lambda b: extraction)

    processed_dir = tmp_path / "processed"
    code = cli.main(
        [
            "--source",
            "openf1",
            "--season",
            "2024",
            "--event",
            "Bahrain Grand Prix",
            "--session",
            "R",
            "--all-drivers",
            "--processed-dir",
            str(processed_dir),
        ]
    )

    assert code == 1
    assert (processed_dir / "2024_bahrain-grand-prix_r_telemetry.parquet").exists()
    assert (processed_dir / "2024_bahrain-grand-prix_r_drivers.parquet").exists()
    assert (processed_dir / "2024_bahrain-grand-prix_r_quality_report.json").exists()
    assert (processed_dir / "2024_bahrain-grand-prix_r_quality_report.md").exists()

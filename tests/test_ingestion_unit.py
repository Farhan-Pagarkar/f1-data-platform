"""Unit tests for FastF1 and OpenF1 ingestion helpers (no network)."""

from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from telemetry_platform.ingestion.fastf1_client import (
    TelemetryIngestionError,
    extract_driver_telemetry,
    get_available_drivers,
)
from telemetry_platform.ingestion.openf1_client import (
    extract_openf1_driver_telemetry,
    extract_openf1_session_telemetry,
    get_openf1_available_drivers,
)


class _FakeLaps(pd.DataFrame):
    """Minimal stand-in mimicking FastF1 Laps.pick_drivers() / get_telemetry()."""

    _metadata = ["_telemetry_df"]

    def __init__(self, *args, telemetry_df: pd.DataFrame | None = None, **kwargs):
        super().__init__(*args, **kwargs)
        self._telemetry_df = telemetry_df if telemetry_df is not None else pd.DataFrame()

    def pick_drivers(self, driver: str) -> "_FakeLaps":
        subset = self[self["Driver"] == driver]
        return _FakeLaps(subset, telemetry_df=self._telemetry_df)

    def get_telemetry(self) -> pd.DataFrame:
        return self._telemetry_df


def test_get_available_drivers_prefers_results_abbreviations() -> None:
    session = SimpleNamespace(
        results=pd.DataFrame({"Abbreviation": ["VER", "PER", "lec"]}),
        laps=pd.DataFrame(),
    )
    assert get_available_drivers(session) == ["LEC", "PER", "VER"]


def test_extract_driver_telemetry_returns_dataframe() -> None:
    telemetry = pd.DataFrame({"Speed": [250.0, 260.0], "RPM": [11000, 11200]})
    laps = _FakeLaps({"Driver": ["VER", "VER"]}, telemetry_df=telemetry)
    session = SimpleNamespace(
        results=pd.DataFrame({"Abbreviation": ["VER"]}),
        laps=laps,
    )

    result = extract_driver_telemetry(session, "ver")
    assert isinstance(result, pd.DataFrame)
    assert len(result) == 2
    assert list(result.columns) == ["Speed", "RPM"]


def test_extract_driver_telemetry_raises_for_unknown_driver() -> None:
    laps = _FakeLaps({"Driver": ["VER"]})
    session = SimpleNamespace(
        results=pd.DataFrame({"Abbreviation": ["VER"]}),
        laps=laps,
    )

    with pytest.raises(TelemetryIngestionError, match="not found"):
        extract_driver_telemetry(session, "HAM")


def test_extract_driver_telemetry_handles_empty_telemetry() -> None:
    laps = _FakeLaps({"Driver": ["VER"]}, telemetry_df=pd.DataFrame())
    session = SimpleNamespace(
        results=pd.DataFrame({"Abbreviation": ["VER"]}),
        laps=laps,
    )

    result = extract_driver_telemetry(session, "VER")
    assert result.empty


class _FakeResponse:
    def __init__(self, payload: list[dict], status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def json(self) -> list[dict]:
        return self._payload


class _FakeHttp:
    def __init__(self, payload: list[dict]) -> None:
        self.payload = payload
        self.calls: list[str] = []

    def get(self, url: str, params=None, timeout: float = 30.0) -> _FakeResponse:
        self.calls.append(url)
        return _FakeResponse(self.payload)


def test_openf1_available_drivers_and_extraction(tmp_path: Path) -> None:
    bundle = {
        "source": "openf1",
        "session": {
            "session_key": 9472,
            "date_start": "2024-03-02T15:00:00+00:00",
            "date_end": "2024-03-02T15:10:00+00:00",
        },
        "drivers": [
            {"driver_number": 1, "name_acronym": "VER"},
            {"driver_number": 16, "name_acronym": "LEC"},
        ],
        "cache_dir": str(tmp_path),
    }

    assert get_openf1_available_drivers(bundle) == ["LEC", "VER"]

    fake_http = _FakeHttp(
        [
            {
                "date": "2024-03-02T15:00:01.000000+00:00",
                "speed": 250,
                "rpm": 11000,
                "n_gear": 6,
                "throttle": 100,
                "brake": 0,
                "drs": 1,
                "driver_number": 1,
                "session_key": 9472,
                "meeting_key": 1229,
            }
        ]
    )
    df = extract_openf1_driver_telemetry(bundle, "ver", chunk_minutes=15, http=fake_http)
    assert len(df) == 1
    assert df.loc[0, "speed"] == 250
    assert len(fake_http.calls) == 1

    # Second call should hit local JSON cache without another HTTP call.
    df_cached = extract_openf1_driver_telemetry(bundle, "VER", chunk_minutes=15, http=fake_http)
    assert len(df_cached) == 1
    assert len(fake_http.calls) == 1


def test_openf1_extraction_raises_for_unknown_driver(tmp_path: Path) -> None:
    bundle = {
        "source": "openf1",
        "session": {
            "session_key": 9472,
            "date_start": "2024-03-02T15:00:00+00:00",
            "date_end": "2024-03-02T15:10:00+00:00",
        },
        "drivers": [{"driver_number": 1, "name_acronym": "VER"}],
        "cache_dir": str(tmp_path),
    }

    with pytest.raises(TelemetryIngestionError, match="not found"):
        extract_openf1_driver_telemetry(bundle, "HAM")


def test_openf1_extraction_handles_404_empty_chunk(tmp_path: Path) -> None:
    bundle = {
        "source": "openf1",
        "session": {
            "session_key": 9472,
            "date_start": "2024-03-02T15:00:00+00:00",
            "date_end": "2024-03-02T15:30:00+00:00",
        },
        "drivers": [{"driver_number": 1, "name_acronym": "VER"}],
        "cache_dir": str(tmp_path),
    }

    class _MixedHttp:
        def __init__(self) -> None:
            self.call_count = 0

        def get(self, url: str, params=None, timeout: float = 30.0) -> _FakeResponse:
            self.call_count += 1
            if self.call_count == 1:
                return _FakeResponse(
                    [{"date": "2024-03-02T15:00:01+00:00", "speed": 200}],
                    status_code=200,
                )
            return _FakeResponse([], status_code=404)

    http = _MixedHttp()
    df = extract_openf1_driver_telemetry(bundle, "VER", chunk_minutes=15, http=http)
    assert len(df) == 1
    assert http.call_count == 2


def test_openf1_session_telemetry_tracks_ok_empty_and_failed_drivers(tmp_path: Path) -> None:
    bundle = {
        "source": "openf1",
        "session": {
            "session_key": 9472,
            "date_start": "2024-03-02T15:00:00+00:00",
            "date_end": "2024-03-02T15:10:00+00:00",
        },
        "drivers": [
            {"driver_number": 16, "name_acronym": "LEC", "full_name": "Charles Leclerc"},
            {"driver_number": 1, "name_acronym": "VER", "full_name": "Max Verstappen"},
            {"driver_number": 1, "name_acronym": "VER", "full_name": "Duplicate VER"},
            {"driver_number": 44, "name_acronym": "HAM", "full_name": "Lewis Hamilton"},
        ],
        "cache_dir": str(tmp_path),
    }

    class _SessionHttp:
        def get(self, url: str, params=None, timeout: float = 30.0) -> _FakeResponse:
            if "driver_number=1&" in url:
                return _FakeResponse(
                    [{"date": "2024-03-02T15:00:01+00:00", "speed": 280, "driver_number": 1}],
                    status_code=200,
                )
            if "driver_number=16&" in url:
                return _FakeResponse([], status_code=404)
            return _FakeResponse([], status_code=500)

    # Avoid sleeping in retry loop during unit test.
    import telemetry_platform.ingestion.openf1_client as openf1_mod

    orig_sleep = openf1_mod.time.sleep
    openf1_mod.time.sleep = lambda _: None
    try:
        extraction = extract_openf1_session_telemetry(bundle, chunk_minutes=15, http=_SessionHttp())
    finally:
        openf1_mod.time.sleep = orig_sleep

    assert len(extraction.drivers) == 3
    assert list(extraction.telemetry_by_driver.keys()) == [1]
    assert extraction.has_empty is True
    assert extraction.has_failures is True

    statuses = {r.driver_number: r.status for r in extraction.results}
    assert statuses == {1: "ok", 16: "empty", 44: "failed"}

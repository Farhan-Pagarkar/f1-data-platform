"""Tests for SessionConfig validation and environment loading."""

from pathlib import Path

import pytest

from telemetry_platform.config import SessionConfig, load_session_config


def test_default_session_config() -> None:
    cfg = SessionConfig()
    assert cfg.season == 2024
    assert cfg.event == "Bahrain Grand Prix"
    assert cfg.session_type == "R"
    assert cfg.driver == "VER"
    assert cfg.source == "openf1"
    assert cfg.to_metadata() == {
        "season": "2024",
        "event": "Bahrain Grand Prix",
        "session": "R",
        "driver": "VER",
        "source": "openf1",
    }


def test_session_config_normalizes_strings() -> None:
    cfg = SessionConfig(
        season=2023,
        event="  Silverstone  ",
        session_type="q",
        driver=" ham ",
        cache_dir=Path("tmp_cache"),
        raw_dir=Path("tmp_raw"),
    )
    assert cfg.event == "Silverstone"
    assert cfg.session_type == "Q"
    assert cfg.driver == "HAM"


def test_session_config_rejects_invalid_source() -> None:
    with pytest.raises(ValueError, match="source must be one of"):
        SessionConfig(source="invalid")


@pytest.mark.parametrize("bad_season", [2017, 1999, True])
def test_session_config_rejects_invalid_season(bad_season: int) -> None:
    with pytest.raises(ValueError):
        SessionConfig(season=bad_season)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"event": "   "},
        {"session_type": ""},
        {"driver": "  "},
    ],
)
def test_session_config_rejects_blank_identifiers(kwargs: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        SessionConfig(**kwargs)


def test_load_session_config_reads_env_and_cli_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("F1_SEASON", "2023")
    monkeypatch.setenv("F1_EVENT", "Monaco Grand Prix")
    monkeypatch.setenv("F1_SESSION", "q")
    monkeypatch.setenv("F1_DRIVER", "lec")
    monkeypatch.setenv("F1_SOURCE", "fastf1")

    cfg = load_session_config(driver="sai")
    assert cfg.season == 2023
    assert cfg.event == "Monaco Grand Prix"
    assert cfg.session_type == "Q"
    assert cfg.driver == "SAI"
    assert cfg.source == "fastf1"

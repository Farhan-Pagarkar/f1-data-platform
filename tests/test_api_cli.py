"""Unit tests for `f1-api` and `f1-db load-metadata` CLIs."""

import pytest

from telemetry_platform.api import cli as api_cli
from telemetry_platform.storage import cli as db_cli


def test_api_serve_cli_uses_single_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    def _fake_run(app, **kwargs):
        captured.update(kwargs)

    import uvicorn

    monkeypatch.setattr(uvicorn, "run", _fake_run)
    code = api_cli.api_main(["serve", "--host", "127.0.0.1", "--port", "9001"])
    assert code == 0
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == 9001
    assert captured["workers"] == 1


def test_db_load_metadata_cli(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(
        db_cli,
        "load_metadata_from_parquet",
        lambda t, d, cfg: {"session_key": 9472, "drivers_loaded": 20},
    )
    code = db_cli.db_main(
        [
            "load-metadata",
            "--telemetry-file",
            "t.parquet",
            "--drivers-file",
            "d.parquet",
        ]
    )
    assert code == 0
    assert "9472 (20 drivers)" in capsys.readouterr().out

"""Unit tests for `f1-kafka` and `f1-stream` CLI entrypoints."""

import pytest

from telemetry_platform.storage import cli as db_cli
from telemetry_platform.streaming import cli as stream_cli
from telemetry_platform.streaming.consumer import ConsumerStats
from telemetry_platform.streaming.processor import ProcessorStats
from telemetry_platform.streaming.producer import ReplayStats
from telemetry_platform.streaming.sink import SinkStats


def test_kafka_topics_cli(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(stream_cli, "ensure_topics", lambda cfg, topics=None: {t: "created" for t in (topics or cfg.required_topics())})
    code = stream_cli.kafka_main(["topics", "--topic", "f1.telemetry.raw", "--partitions", "4"])
    assert code == 0
    assert "f1.telemetry.raw: created" in capsys.readouterr().out


def test_stream_replay_cli_returns_nonzero_on_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stream_cli,
        "replay_telemetry",
        lambda *args, **kwargs: ReplayStats(selected_records=2, produced=2, delivered=1, failed=1),
    )
    code = stream_cli.stream_main(["replay", "--speed", "100", "--limit", "2"])
    assert code == 1


def test_stream_consume_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    def _fake_consume(cfg, **kwargs):
        captured["topic"] = cfg.topic
        captured["group_id"] = cfg.group_id
        captured["max_messages"] = kwargs["max_messages"]
        return ConsumerStats(consumed=5)

    monkeypatch.setattr(stream_cli, "consume_telemetry", _fake_consume)
    code = stream_cli.stream_main(
        ["consume", "--topic", "f1.telemetry.raw", "--group-id", "g1", "--max-messages", "5"]
    )
    assert code == 0
    assert captured == {"topic": "f1.telemetry.raw", "group_id": "g1", "max_messages": 5}


def test_db_init_cli(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(db_cli, "init_database", lambda cfg: None)
    code = db_cli.db_main(["init", "--host", "localhost", "--dbname", "f1_telemetry"])
    assert code == 0
    assert "Initialized database schema" in capsys.readouterr().out


def test_process_cli_returns_nonzero_on_delivery_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stream_cli,
        "run_processor",
        lambda *args, **kwargs: ProcessorStats(received=2, processed=1, delivery_failures=1),
    )
    assert stream_cli.process_main(["consume", "--group-id", "f1-telemetry-processor"]) == 1


def test_sink_cli_returns_nonzero_on_db_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stream_cli,
        "run_postgres_sink",
        lambda *args, **kwargs: SinkStats(consumed=1, db_failures=1),
    )
    assert stream_cli.sink_main(["consume", "--group-id", "f1-telemetry-storage"]) == 1


def test_sink_cli_returns_nonzero_on_dlq_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stream_cli,
        "run_postgres_sink",
        lambda *args, **kwargs: SinkStats(consumed=0, dlq_failures=1),
    )
    assert stream_cli.sink_main(["consume", "--group-id", "f1-telemetry-storage"]) == 1

"""Unit tests for Kafka replay ordering, pacing, filtering, and delivery tracking."""

import threading
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from telemetry_platform.streaming import (
    KafkaConfig,
    compute_replay_delay_seconds,
    load_replay_dataframe,
    replay_telemetry,
    validate_replay_speed,
)


def _write_sample_parquet(path: Path) -> Path:
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                [
                    "2024-03-02T15:00:00.250Z",
                    "2024-03-02T15:00:00.000Z",
                    "2024-03-02T15:00:00.000Z",
                    "2024-03-02T15:00:00.500Z",
                ],
                format="ISO8601",
                utc=True,
            ).as_unit("ns"),
            "session_key": pd.Series([9472, 9472, 9472, 9472], dtype="Int64"),
            "meeting_key": pd.Series([1229, 1229, 1229, 1229], dtype="Int64"),
            "driver_number": pd.Series([1, 16, 1, 1], dtype="Int64"),
            "speed_kph": pd.Series([210.0, 190.0, 200.0, 220.0], dtype="Float64"),
            "rpm": pd.Series([10500, 10000, 10200, 10800], dtype="Int64"),
            "gear": pd.Series([5, 4, 5, 6], dtype="Int64"),
            "throttle_pct": pd.Series([100.0, 80.0, 90.0, 100.0], dtype="Float64"),
            "brake_pressed": pd.Series([False, True, False, False], dtype="boolean"),
            "drs_status": pd.Series([0, 0, 0, 12], dtype="Int64"),
            "source": pd.Series(["openf1", "openf1", "openf1", "openf1"], dtype="string"),
        }
    )
    df.to_parquet(path, index=False)
    return path


class _FakeProducer:
    def __init__(self, *, fail_on_index: int | None = None, backpressure_once: bool = False) -> None:
        self.messages: list[dict[str, Any]] = []
        self.pending: list[tuple[Any, Any]] = []
        self.fail_on_index = fail_on_index
        self.backpressure_once = backpressure_once
        self.flushed = False
        self.poll_calls = 0

    def produce(self, *, topic: str, key: bytes, value: bytes, timestamp: int, on_delivery: Any) -> None:
        if self.backpressure_once:
            self.backpressure_once = False
            raise BufferError("local queue full")
        idx = len(self.messages)
        self.messages.append({"topic": topic, "key": key, "value": value, "timestamp": timestamp})
        err = "broker error" if self.fail_on_index == idx else None
        self.pending.append((on_delivery, err))

    def poll(self, timeout: float) -> int:
        self.poll_calls += 1
        while self.pending:
            cb, err = self.pending.pop(0)
            cb(err, object())
        return 0

    def flush(self, timeout: float) -> int:
        self.flushed = True
        self.poll(0)
        return 0


def test_replay_speed_validation_and_delay_calculation() -> None:
    assert validate_replay_speed(10) == 10.0
    assert compute_replay_delay_seconds(None, 1000, 10.0) == 0.0
    assert compute_replay_delay_seconds(1000, 1000, 10.0) == 0.0
    assert compute_replay_delay_seconds(1000, 2000, 10.0) == pytest.approx(0.1)
    assert compute_replay_delay_seconds(2000, 1000, 10.0) == 0.0

    for bad in (0, -5, float("nan"), float("inf"), True):
        with pytest.raises(ValueError):
            validate_replay_speed(bad)  # type: ignore[arg-type]


def test_load_replay_dataframe_sorts_filters_and_limits(tmp_path: Path) -> None:
    path = _write_sample_parquet(tmp_path / "telemetry.parquet")

    full = load_replay_dataframe(path)
    assert full["driver_number"].tolist() == [1, 16, 1, 1]
    assert full["timestamp"].is_monotonic_increasing

    filtered = load_replay_dataframe(
        path,
        start_time="2024-03-02T15:00:00.200Z",
        end_time="2024-03-02T15:00:00.500Z",
    )
    assert len(filtered) == 2

    limited = load_replay_dataframe(path, limit=2)
    assert len(limited) == 2
    assert limited["driver_number"].tolist() == [1, 16]


def test_replay_telemetry_tracks_deliveries_keys_and_backpressure(tmp_path: Path) -> None:
    path = _write_sample_parquet(tmp_path / "telemetry.parquet")
    fake = _FakeProducer(fail_on_index=2, backpressure_once=True)
    cfg = KafkaConfig()

    stats = replay_telemetry(path, cfg, speed=10000.0, producer=fake)

    assert stats.selected_records == 4
    assert stats.produced == 4
    assert stats.delivered == 3
    assert stats.failed == 1
    assert stats.drivers_seen == {1, 16}
    assert fake.flushed is True
    assert fake.messages[0]["key"] == b"9472:1"
    assert fake.messages[1]["key"] == b"9472:16"
    assert fake.messages[0]["timestamp"] == 1709391600000
    assert fake.messages[0]["timestamp"] == fake.messages[1]["timestamp"]


def test_replay_telemetry_stops_cleanly_on_interrupt(tmp_path: Path) -> None:
    path = _write_sample_parquet(tmp_path / "telemetry.parquet")
    fake = _FakeProducer()
    stop_event = threading.Event()
    stop_event.set()

    stats = replay_telemetry(path, KafkaConfig(), speed=10.0, producer=fake, stop_event=stop_event)

    assert stats.interrupted is True
    assert stats.produced == 0
    assert fake.flushed is True

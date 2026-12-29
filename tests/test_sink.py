"""Unit tests for the Kafka-to-PostgreSQL sink service."""

import json
import threading
from typing import Any

from telemetry_platform.storage import PostgresConfig
from telemetry_platform.streaming import KafkaConfig, run_postgres_sink


class _FakeMessage:
    def __init__(self, topic: str, value: bytes, offset: int = 0) -> None:
        self._topic = topic
        self._value = value
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes:
        return self._value

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def error(self) -> None:
        return None


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage | None]) -> None:
        self._messages = list(messages)
        self.subscribed: list[str] = []
        self.committed: list[int] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout: float) -> _FakeMessage | None:
        if not self._messages:
            return None
        return self._messages.pop(0)

    def commit(self, *, message: _FakeMessage, asynchronous: bool = False) -> None:
        self.committed.append(message.offset())

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, *, rowcounts: list[int] | None = None, fail_at_call: int | None = None) -> None:
        self._rowcounts = list(rowcounts) if rowcounts is not None else []
        self._fail_at_call = fail_at_call
        self._call_index = 0
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> Any:
        conn = self

        class _Cur:
            def __init__(self) -> None:
                self.rowcount = 1

            def __enter__(self) -> "_Cur":
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def execute(self, sql: str, params: Any = None) -> None:
                idx = conn._call_index
                conn._call_index += 1
                if conn._fail_at_call == idx:
                    raise RuntimeError("pg down")
                self.rowcount = conn._rowcounts.pop(0) if conn._rowcounts else 1

        return _Cur()

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _payloads() -> tuple[bytes, bytes, bytes]:
    proc = json.dumps(
        {
            "event_id": "evt-1",
            "session_key": 9472,
            "meeting_key": 1229,
            "driver_number": 1,
            "timestamp": "2024-03-02T15:00:00+00:00",
            "speed_kph": 300.0,
            "rpm": 11500,
            "gear": 8,
            "throttle_pct": 100.0,
            "brake_pressed": False,
            "drs_status": 12,
            "source": "openf1",
            "quality_status": "ok",
            "quality_flags": [],
            "processed_at": "2026-12-29T12:00:00+00:00",
        }
    ).encode()
    anom = json.dumps(
        {
            "anomaly_id": "anom-1",
            "event_id": "evt-1",
            "session_key": 9472,
            "driver_number": 1,
            "timestamp": "2024-03-02T15:00:00+00:00",
            "rule_id": "THROTTLE_OUT_OF_RANGE",
            "severity": "warning",
            "observed_value": 104.0,
            "expected_range": {"min": 0, "max": 100},
            "detected_at": "2026-12-29T12:00:00+00:00",
            "description": "throttle out of range",
        }
    ).encode()
    dlq = json.dumps(
        {
            "dead_letter_id": "dlq-1",
            "original_topic": "f1.telemetry.raw",
            "original_partition": 0,
            "original_offset": 9,
            "original_key": "9472:1",
            "original_payload": "{bad",
            "error_category": "malformed_json",
            "error_details": ["bad"],
            "received_at": "2026-12-29T12:00:00+00:00",
        }
    ).encode()
    return proc, anom, dlq


def test_sink_routes_topics_tracks_duplicates_and_commits_offsets() -> None:
    proc, anom, dlq = _payloads()
    consumer = _FakeConsumer(
        [
            _FakeMessage("f1.telemetry.processed", proc, offset=0),
            _FakeMessage("f1.telemetry.processed", proc, offset=1),
            _FakeMessage("f1.telemetry.anomalies", anom, offset=2),
            _FakeMessage("f1.telemetry.dead-letter", dlq, offset=3),
            _FakeMessage("f1.telemetry.processed", b"{bad-json", offset=4),
        ]
    )
    conn = _FakeConnection(rowcounts=[1, 0, 1, 1])

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=5,
        consumer=consumer,
        connection=conn,
    )

    assert consumer.subscribed == [
        "f1.telemetry.processed",
        "f1.telemetry.anomalies",
        "f1.telemetry.dead-letter",
    ]
    assert stats.consumed == 4
    assert stats.telemetry_inserted == 1
    assert stats.duplicates_ignored == 1
    assert stats.anomalies_inserted == 1
    assert stats.dead_letters_inserted == 1
    assert stats.rejected == 1
    assert stats.db_failures == 0
    assert conn.commits == 4
    assert consumer.committed == [0, 1, 2, 3]
    assert consumer.closed is True


def test_sink_rolls_back_and_leaves_offset_uncommitted_on_db_failure() -> None:
    proc, _, _ = _payloads()
    consumer = _FakeConsumer([_FakeMessage("f1.telemetry.processed", proc, offset=5)])
    conn = _FakeConnection(fail_at_call=0)

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=1,
        consumer=consumer,
        connection=conn,
    )

    assert stats.db_failures == 1
    assert stats.consumed == 0
    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert consumer.committed == []


def test_sink_stops_cleanly_on_stop_event() -> None:
    stop_event = threading.Event()
    stop_event.set()
    consumer = _FakeConsumer([])
    conn = _FakeConnection()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        consumer=consumer,
        connection=conn,
        stop_event=stop_event,
    )
    assert stats.interrupted is True
    assert consumer.closed is True

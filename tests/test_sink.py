"""Unit tests for the hardened Kafka-to-PostgreSQL sink service."""

import json
import threading
from typing import Any

from telemetry_platform.storage import PostgresConfig
from telemetry_platform.streaming import (
    KafkaConfig,
    build_dead_letter_id,
    deserialize_event,
    run_postgres_sink,
)


class _FakeMessage:
    def __init__(
        self,
        topic: str,
        value: bytes | None,
        *,
        key: bytes | None = b"9472:1",
        partition: int = 0,
        offset: int = 0,
    ) -> None:
        self._topic = topic
        self._value = value
        self._key = key
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def error(self) -> None:
        return None


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage | None]) -> None:
        self._messages = list(messages)
        self.subscribed: list[str] = []
        self.committed: list[tuple[str, int, int]] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout: float) -> _FakeMessage | None:
        if not self._messages:
            return None
        return self._messages.pop(0)

    def commit(self, *, message: _FakeMessage, asynchronous: bool = False) -> None:
        self.committed.append((message.topic(), message.partition(), message.offset()))

    def close(self) -> None:
        self.closed = True


class _FakeProducer:
    def __init__(self, *, fail_delivery: bool = False) -> None:
        self.produced: list[dict[str, Any]] = []
        self.pending: list[tuple[Any, Any]] = []
        self.fail_delivery = fail_delivery
        self.flushed = 0

    def produce(
        self,
        *,
        topic: str,
        key: bytes | None,
        value: bytes,
        on_delivery: Any,
    ) -> None:
        self.produced.append({"topic": topic, "key": key, "value": value})
        err = "broker error" if self.fail_delivery else None
        self.pending.append((on_delivery, err))

    def poll(self, timeout: float) -> int:
        while self.pending:
            cb, err = self.pending.pop(0)
            cb(err, object())
        return 0

    def flush(self, timeout: float) -> int:
        self.flushed += 1
        self.poll(0)
        return 0


class _FakeConnection:
    def __init__(
        self,
        *,
        rowcounts: list[int] | None = None,
        fail_calls: set[int] | None = None,
        always_fail: bool = False,
    ) -> None:
        self._rowcounts = list(rowcounts) if rowcounts is not None else []
        self._fail_calls = set(fail_calls or ())
        self._always_fail = always_fail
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
                if conn._always_fail or idx in conn._fail_calls:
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


def test_sink_routes_valid_messages_tracks_duplicates_and_commits() -> None:
    proc, anom, dlq = _payloads()
    consumer = _FakeConsumer(
        [
            _FakeMessage("f1.telemetry.processed", proc, offset=0),
            _FakeMessage("f1.telemetry.processed", proc, offset=1),
            _FakeMessage("f1.telemetry.anomalies", anom, offset=2),
            _FakeMessage("f1.telemetry.dead-letter", dlq, offset=3),
        ]
    )
    conn = _FakeConnection(rowcounts=[1, 0, 1, 1])
    dlq_prod = _FakeProducer()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=4,
        consumer=consumer,
        dlq_producer=dlq_prod,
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
    assert stats.sink_dead_lettered == 0
    assert dlq_prod.produced == []
    assert conn.commits == 4
    assert consumer.committed == [
        ("f1.telemetry.processed", 0, 0),
        ("f1.telemetry.processed", 0, 1),
        ("f1.telemetry.anomalies", 0, 2),
        ("f1.telemetry.dead-letter", 0, 3),
    ]
    assert consumer.closed is True


def test_sink_routes_permanent_failures_to_sink_dlq_without_loops() -> None:
    missing_fields = json.dumps({"event_id": "evt-2"}).encode()
    bad_ts = json.dumps(
        {
            "event_id": "evt-3",
            "session_key": 9472,
            "driver_number": 1,
            "timestamp": "not-a-timestamp",
            "source": "openf1",
            "quality_status": "ok",
            "quality_flags": [],
            "processed_at": "2026-12-29T12:00:00+00:00",
        }
    ).encode()
    bad_types = json.dumps(
        {
            "event_id": "evt-4",
            "session_key": "9472",
            "driver_number": 1,
            "timestamp": "2024-03-02T15:00:00+00:00",
            "source": "openf1",
            "quality_status": "ok",
            "quality_flags": "bad",
            "processed_at": "2026-12-29T12:00:00+00:00",
        }
    ).encode()
    malformed_dlq = b"{bad-dlq-json"

    consumer = _FakeConsumer(
        [
            _FakeMessage("f1.telemetry.processed", b"{bad-json", offset=10),
            _FakeMessage("f1.telemetry.processed", missing_fields, offset=11),
            _FakeMessage("f1.telemetry.processed", bad_ts, offset=12),
            _FakeMessage("f1.telemetry.processed", bad_types, offset=13),
            # Invalid message arriving on f1.telemetry.dead-letter must go to sink DLQ, not itself.
            _FakeMessage("f1.telemetry.dead-letter", malformed_dlq, partition=2, offset=14),
        ]
    )
    conn = _FakeConnection()
    dlq_prod = _FakeProducer()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=5,
        consumer=consumer,
        dlq_producer=dlq_prod,
        connection=conn,
    )

    assert stats.sink_dead_lettered == 5
    assert stats.dlq_failures == 0
    assert stats.consumed == 0
    assert conn.commits == 0
    assert len(consumer.committed) == 5
    assert len(dlq_prod.produced) == 5
    assert all(p["topic"] == "f1.telemetry.sink-dead-letter" for p in dlq_prod.produced)

    categories = [deserialize_event(p["value"])["error_category"] for p in dlq_prod.produced]
    assert categories == [
        "malformed_json",
        "missing_required_fields",
        "invalid_timestamp",
        "invalid_field_types",
        "malformed_json",
    ]
    last_dlq = deserialize_event(dlq_prod.produced[-1]["value"])
    assert last_dlq["dead_letter_id"] == build_dead_letter_id("f1.telemetry.dead-letter", 2, 14)
    assert last_dlq["original_payload"] == "{bad-dlq-json"


def test_sink_duplicate_dlq_delivery_produces_identical_id() -> None:
    msg1 = _FakeMessage("f1.telemetry.processed", b"{bad", partition=1, offset=7)
    msg2 = _FakeMessage("f1.telemetry.processed", b"{bad", partition=1, offset=7)
    dlq_prod = _FakeProducer()

    run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=2,
        consumer=_FakeConsumer([msg1, msg2]),
        dlq_producer=dlq_prod,
        connection=_FakeConnection(),
    )

    id1 = deserialize_event(dlq_prod.produced[0]["value"])["dead_letter_id"]
    id2 = deserialize_event(dlq_prod.produced[1]["value"])["dead_letter_id"]
    assert id1 == id2 == build_dead_letter_id("f1.telemetry.processed", 1, 7)


def test_sink_does_not_commit_offset_when_dlq_delivery_fails() -> None:
    consumer = _FakeConsumer([_FakeMessage("f1.telemetry.processed", b"{bad", offset=5)])
    dlq_prod = _FakeProducer(fail_delivery=True)

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=1,
        consumer=consumer,
        dlq_producer=dlq_prod,
        connection=_FakeConnection(),
    )

    assert stats.dlq_failures == 1
    assert stats.sink_dead_lettered == 0
    assert consumer.committed == []


def test_sink_retries_transient_db_failure_then_succeeds() -> None:
    proc, _, _ = _payloads()
    consumer = _FakeConsumer([_FakeMessage("f1.telemetry.processed", proc, offset=0)])
    conn = _FakeConnection(fail_calls={0})
    dlq_prod = _FakeProducer()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=1,
        max_transient_retries=2,
        retry_backoff_s=0.0,
        consumer=consumer,
        dlq_producer=dlq_prod,
        connection=conn,
    )

    assert stats.transient_retries == 1
    assert stats.db_failures == 0
    assert stats.consumed == 1
    assert dlq_prod.produced == []
    assert conn.rollbacks == 1
    assert conn.commits == 1
    assert consumer.committed == [("f1.telemetry.processed", 0, 0)]


def test_sink_blocks_partition_after_exhausted_db_error_without_blocking_other_partition() -> None:
    proc, _, _ = _payloads()
    # Partition 0 fails permanently (exhausts retries); partition 0 offset 1 must not commit ahead.
    # Partition 1 offset 0 arrives after partition 0 fails; verify partition 1 still commits.
    class _PartitionFailConn(_FakeConnection):
        def cursor(self) -> Any:
            conn = self

            class _Cur:
                rowcount = 1

                def __enter__(self) -> "_Cur":
                    return self

                def __exit__(self, *args: object) -> None:
                    return None

                def execute(self, sql: str, params: Any = None) -> None:
                    parsed_payload = json.loads(params["payload"])
                    if parsed_payload["driver_number"] == 99:
                        raise RuntimeError("transient error")
                    conn.rowcount = 1

            return _Cur()

    bad_driver_proc = json.loads(proc)
    bad_driver_proc["driver_number"] = 99
    p0_fail = _FakeMessage("f1.telemetry.processed", json.dumps(bad_driver_proc).encode(), partition=0, offset=0)
    p0_later = _FakeMessage("f1.telemetry.processed", proc, partition=0, offset=1)
    p1_ok = _FakeMessage("f1.telemetry.processed", proc, partition=1, offset=0)

    consumer = _FakeConsumer([p0_fail, p0_later, p1_ok])
    dlq_prod = _FakeProducer()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        max_messages=2,
        max_transient_retries=1,
        retry_backoff_s=0.0,
        consumer=consumer,
        dlq_producer=dlq_prod,
        connection=_PartitionFailConn(),
    )

    assert stats.db_failures == 1
    assert stats.transient_retries == 1
    assert dlq_prod.produced == []
    assert consumer.committed == [("f1.telemetry.processed", 1, 0)]


def test_sink_stops_cleanly_on_stop_event() -> None:
    stop_event = threading.Event()
    stop_event.set()
    consumer = _FakeConsumer([])
    conn = _FakeConnection()

    stats = run_postgres_sink(
        KafkaConfig(),
        PostgresConfig(),
        consumer=consumer,
        dlq_producer=_FakeProducer(),
        connection=conn,
        stop_event=stop_event,
    )
    assert stats.interrupted is True
    assert consumer.closed is True

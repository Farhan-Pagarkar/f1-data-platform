"""Unit tests for the Kafka stream processor and dead-letter routing."""

import json
import threading
from typing import Any

from telemetry_platform.streaming import (
    KafkaConfig,
    deserialize_event,
    process_raw_message,
    run_processor,
    serialize_event,
)


class _FakeMessage:
    def __init__(
        self,
        value: bytes | None,
        *,
        topic: str = "f1.telemetry.raw",
        key: bytes | None = b"9472:1",
        partition: int = 0,
        offset: int = 0,
        err: Any = None,
    ) -> None:
        self._value = value
        self._topic = topic
        self._key = key
        self._partition = partition
        self._offset = offset
        self._err = err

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

    def error(self) -> Any:
        return self._err


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage | None]) -> None:
        self._messages = list(messages)
        self.subscribed: list[str] = []
        self.committed: list[tuple[int, int]] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout: float) -> _FakeMessage | None:
        if not self._messages:
            return None
        return self._messages.pop(0)

    def commit(self, *, message: _FakeMessage, asynchronous: bool = False) -> None:
        self.committed.append((message.partition(), message.offset()))

    def close(self) -> None:
        self.closed = True


class _FakeProducer:
    def __init__(self, *, fail_topic: str | None = None) -> None:
        self.produced: list[dict[str, Any]] = []
        self.pending: list[tuple[Any, Any]] = []
        self.fail_topic = fail_topic
        self.flush_calls = 0

    def produce(
        self,
        *,
        topic: str,
        key: bytes | None,
        value: bytes,
        on_delivery: Any,
        timestamp: int | None = None,
    ) -> None:
        self.produced.append({"topic": topic, "key": key, "value": value, "timestamp": timestamp})
        err = "broker failure" if self.fail_topic == topic else None
        self.pending.append((on_delivery, err))

    def poll(self, timeout: float) -> int:
        while self.pending:
            cb, err = self.pending.pop(0)
            cb(err, object())
        return 0

    def flush(self, timeout: float) -> int:
        self.flush_calls += 1
        self.poll(0)
        return 0


def _raw_event_bytes(**overrides) -> bytes:
    event = {
        "event_id": "evt-123",
        "schema_version": "1.0.0",
        "timestamp": "2024-03-02T15:00:00.068000+00:00",
        "session_key": 9472,
        "meeting_key": 1229,
        "driver_number": 1,
        "speed_kph": 287.0,
        "rpm": 11500,
        "gear": 7,
        "throttle_pct": 104.0,
        "brake_pressed": False,
        "drs_status": 12,
        "source": "openf1",
    }
    event.update(overrides)
    return serialize_event(event)


def test_process_raw_message_classifies_valid_and_invalid_payloads() -> None:
    malformed = process_raw_message(_FakeMessage(b"{invalid", partition=1, offset=5))
    assert malformed.kind == "dead_letter"
    assert malformed.dead_letter_event is not None
    assert malformed.dead_letter_event["error_category"] == "malformed_json"
    assert malformed.dead_letter_event["original_partition"] == 1
    assert malformed.dead_letter_event["original_offset"] == 5

    missing_fields = process_raw_message(_FakeMessage(json.dumps({"event_id": "x"}).encode()))
    assert missing_fields.kind == "dead_letter"
    assert missing_fields.dead_letter_event is not None
    assert missing_fields.dead_letter_event["error_category"] == "schema_validation_failed"

    bad_version = process_raw_message(_FakeMessage(_raw_event_bytes(schema_version="9.9.9")))
    assert bad_version.kind == "dead_letter"
    assert bad_version.dead_letter_event is not None
    assert bad_version.dead_letter_event["error_category"] == "unsupported_schema_version"

    valid = process_raw_message(_FakeMessage(_raw_event_bytes()))
    assert valid.kind == "valid"
    assert valid.processed_event is not None
    assert valid.processed_event["quality_status"] == "warning"
    assert valid.processed_event["throttle_pct"] == 104.0
    assert len(valid.anomaly_events) == 1


def test_run_processor_routes_outputs_and_commits_after_delivery() -> None:
    messages = [
        _FakeMessage(_raw_event_bytes(), partition=0, offset=10),
        _FakeMessage(b"not-json", partition=0, offset=11, key=b"9472:2"),
    ]
    consumer = _FakeConsumer(messages)
    producer = _FakeProducer()

    stats = run_processor(
        KafkaConfig(),
        batch_size=10,
        max_messages=2,
        consumer=consumer,
        producer=producer,
    )

    assert consumer.closed is True
    assert stats.received == 2
    assert stats.processed == 1
    assert stats.anomalies_generated == 1
    assert stats.dead_lettered == 1
    assert stats.delivery_failures == 0
    assert consumer.committed == [(0, 11)]

    topics_sent = [item["topic"] for item in producer.produced]
    assert topics_sent == [
        "f1.telemetry.processed",
        "f1.telemetry.anomalies",
        "f1.telemetry.dead-letter",
    ]
    dlq_payload = deserialize_event(producer.produced[2]["value"])
    assert dlq_payload["original_payload"] == "not-json"


def test_run_processor_skips_offset_commit_on_delivery_failure() -> None:
    consumer = _FakeConsumer([_FakeMessage(_raw_event_bytes(), partition=0, offset=7)])
    producer = _FakeProducer(fail_topic="f1.telemetry.anomalies")

    stats = run_processor(
        KafkaConfig(),
        batch_size=1,
        max_messages=1,
        consumer=consumer,
        producer=producer,
    )

    assert stats.delivery_failures == 1
    assert consumer.committed == []


def test_run_processor_stops_cleanly_on_stop_event() -> None:
    stop_event = threading.Event()
    stop_event.set()
    consumer = _FakeConsumer([_FakeMessage(_raw_event_bytes(), offset=0)])
    producer = _FakeProducer()

    stats = run_processor(KafkaConfig(), consumer=consumer, producer=producer, stop_event=stop_event)
    assert stats.interrupted is True
    assert stats.received == 0
    assert consumer.closed is True

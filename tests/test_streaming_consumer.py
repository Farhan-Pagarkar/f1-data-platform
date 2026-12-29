"""Unit tests for Kafka consumer validation, commit discipline, and shutdown."""

import json
import threading
from typing import Any

from telemetry_platform.streaming import KafkaConfig, consume_telemetry, serialize_event


class _FakeError:
    def __init__(self, code: int, text: str = "err") -> None:
        self._code = code
        self._text = text

    def code(self) -> int:
        return self._code

    def __str__(self) -> str:
        return self._text


class _FakeMessage:
    def __init__(
        self,
        value: bytes | None,
        *,
        key: bytes = b"9472:1",
        partition: int = 0,
        offset: int = 0,
        err: Any = None,
    ) -> None:
        self._value = value
        self._key = key
        self._partition = partition
        self._offset = offset
        self._err = err

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes:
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
        self.committed_offsets: list[int] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout: float) -> _FakeMessage | None:
        if not self._messages:
            return None
        return self._messages.pop(0)

    def commit(self, *, message: _FakeMessage, asynchronous: bool = False) -> None:
        self.committed_offsets.append(message.offset())

    def close(self) -> None:
        self.closed = True


def _valid_event_bytes() -> bytes:
    return serialize_event(
        {
            "event_id": "abc123",
            "schema_version": "1.0.0",
            "timestamp": "2024-03-02T15:00:00+00:00",
            "session_key": 9472,
            "meeting_key": 1229,
            "driver_number": 1,
            "speed_kph": 290.0,
            "rpm": 11200,
            "gear": 7,
            "throttle_pct": 100.0,
            "brake_pressed": False,
            "drs_status": 12,
            "source": "openf1",
        }
    )


def test_consumer_commits_only_valid_events_and_rejects_bad_payloads() -> None:
    bad_schema = json.dumps({"event_id": "x"}).encode("utf-8")
    messages = [
        _FakeMessage(b"{not-json", offset=0),
        _FakeMessage(bad_schema, offset=1),
        _FakeMessage(None, err=_FakeError(-191, "EOF"), offset=2),
        _FakeMessage(None, err=_FakeError(-195, "broker down"), offset=3),
        _FakeMessage(_valid_event_bytes(), offset=4),
    ]
    fake = _FakeConsumer(messages)

    stats = consume_telemetry(
        KafkaConfig(topic="f1.telemetry.raw", group_id="test-group"),
        max_messages=3,
        consumer=fake,
    )

    assert fake.subscribed == ["f1.telemetry.raw"]
    assert fake.closed is True
    assert stats.consumed == 1
    assert stats.rejected == 2
    assert stats.drivers_seen == {1}
    assert stats.last_timestamp == "2024-03-02T15:00:00+00:00"
    assert len(stats.sample_events) == 1
    assert fake.committed_offsets == [4]


def test_consumer_stops_on_stop_event() -> None:
    stop_event = threading.Event()
    stop_event.set()
    fake = _FakeConsumer([_FakeMessage(_valid_event_bytes(), offset=0)])

    stats = consume_telemetry(KafkaConfig(), consumer=fake, stop_event=stop_event)

    assert stats.interrupted is True
    assert stats.consumed == 0
    assert fake.closed is True

"""Unit tests for Kafka event serialization, validation, and identifiers."""

import numpy as np
import pandas as pd
import pytest

from telemetry_platform.streaming import (
    EVENT_FIELDS,
    EVENT_SCHEMA_VERSION,
    build_event_id,
    build_message_key,
    deserialize_event,
    row_to_event,
    serialize_event,
    timestamp_to_epoch_ms,
    timestamp_to_iso_utc,
    validate_event,
)


def _sample_row() -> dict:
    return {
        "timestamp": pd.Timestamp("2024-03-02T15:00:00.068000+00:00"),
        "session_key": np.int64(9472),
        "meeting_key": np.int64(1229),
        "driver_number": np.int64(1),
        "speed_kph": np.float64(310.5),
        "rpm": np.int64(11800),
        "gear": np.int64(8),
        "throttle_pct": np.float64(104.0),  # Keep upstream sensor value untouched.
        "brake_pressed": np.bool_(False),
        "drs_status": np.int64(12),
        "source": "openf1",
    }


def test_event_serialization_preserves_values_and_numpy_scalars() -> None:
    row = _sample_row()
    event = row_to_event(row)

    assert tuple(event.keys()) == EVENT_FIELDS
    assert event["schema_version"] == EVENT_SCHEMA_VERSION
    assert event["timestamp"] == "2024-03-02T15:00:00.068000+00:00"
    assert event["throttle_pct"] == 104.0
    assert event["brake_pressed"] is False
    assert type(event["session_key"]) is int
    assert type(event["speed_kph"]) is float

    encoded = serialize_event(event)
    decoded = deserialize_event(encoded)
    assert decoded == event
    assert validate_event(decoded) == []


def test_deterministic_event_id_and_message_key() -> None:
    ts = "2024-03-02T15:00:00.068000+00:00"
    id1 = build_event_id(9472, 1, ts)
    id2 = build_event_id(np.int64(9472), np.int64(1), ts)
    id_other = build_event_id(9472, 16, ts)

    assert id1 == id2
    assert id1 != id_other
    assert build_message_key(9472, 1) == "9472:1"


def test_nullable_fields_serialize_as_json_null() -> None:
    row = _sample_row()
    row["rpm"] = pd.NA
    row["gear"] = None
    row["throttle_pct"] = np.nan
    row["brake_pressed"] = pd.NA
    row["drs_status"] = pd.NA

    event = row_to_event(row)
    assert event["rpm"] is None
    assert event["gear"] is None
    assert event["throttle_pct"] is None
    assert event["brake_pressed"] is None
    assert event["drs_status"] is None

    decoded = deserialize_event(serialize_event(event))
    assert decoded["throttle_pct"] is None
    assert validate_event(decoded) == []


def test_timestamp_helpers_reject_naive_and_null() -> None:
    ts = pd.Timestamp("2024-03-02T15:00:00+00:00")
    assert timestamp_to_iso_utc(ts) == "2024-03-02T15:00:00+00:00"
    assert timestamp_to_epoch_ms(ts) == 1709391600000

    with pytest.raises(ValueError, match="timezone-aware"):
        timestamp_to_iso_utc(pd.Timestamp("2024-03-02 15:00:00"))
    with pytest.raises(ValueError, match="null"):
        timestamp_to_iso_utc(None)


def test_deserialize_rejects_nan_infinity_and_non_object() -> None:
    with pytest.raises(ValueError, match="Non-standard JSON"):
        deserialize_event('{"speed_kph": NaN}')
    with pytest.raises(ValueError, match="Non-standard JSON"):
        deserialize_event('{"speed_kph": Infinity}')
    with pytest.raises(ValueError, match="JSON object"):
        deserialize_event("[1, 2, 3]")


def test_row_to_event_rejects_infinity() -> None:
    row = _sample_row()
    row["speed_kph"] = float("inf")
    with pytest.raises(ValueError, match="Non-finite"):
        row_to_event(row)


def test_validate_event_reports_missing_and_bad_types() -> None:
    bad = {"event_id": "", "session_key": "9472", "brake_pressed": "no"}
    errors = validate_event(bad)
    assert any("Missing required fields" in e for e in errors)
    assert any("session_key" in e for e in errors)
    assert any("brake_pressed" in e for e in errors)

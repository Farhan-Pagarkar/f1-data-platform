"""Kafka event contract serialization, deserialization, and validation."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

EVENT_SCHEMA_VERSION = "1.0.0"

EVENT_FIELDS: tuple[str, ...] = (
    "event_id",
    "schema_version",
    "timestamp",
    "session_key",
    "meeting_key",
    "driver_number",
    "speed_kph",
    "rpm",
    "gear",
    "throttle_pct",
    "brake_pressed",
    "drs_status",
    "source",
)


def _reject_non_finite_json_constant(token: str) -> Any:
    raise ValueError(f"Non-standard JSON numeric value is not allowed: {token}")


def _to_python_scalar(value: Any) -> Any:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(value, (np.bool_, bool)):
        return bool(value)
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, (np.floating, float)):
        converted = float(value)
        if not math.isfinite(converted):
            raise ValueError(f"Non-finite floating point value is not allowed: {converted!r}")
        return converted
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return value
    return value


def _parse_timestamp_utc(value: Any) -> datetime:
    if value is None:
        raise ValueError("timestamp cannot be null")
    if isinstance(value, pd.Timestamp):
        if pd.isna(value):
            raise ValueError("timestamp cannot be NaT")
        if value.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware UTC")
        return value.tz_convert("UTC").to_pydatetime()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware UTC")
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("timestamp string cannot be empty")
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timestamp string must include a timezone offset")
        return parsed.astimezone(timezone.utc)
    raise ValueError(f"Unsupported timestamp type: {type(value).__name__}")


def timestamp_to_iso_utc(value: Any) -> str:
    """Format a timezone-aware timestamp as an ISO-8601 UTC string."""
    dt = _parse_timestamp_utc(value)
    return dt.isoformat()


def timestamp_to_epoch_ms(value: Any) -> int:
    """Convert a timezone-aware timestamp to epoch milliseconds for Kafka record metadata."""
    dt = _parse_timestamp_utc(value)
    return int(round(dt.timestamp() * 1000.0))


def build_message_key(session_key: Any, driver_number: Any) -> str:
    """Build Kafka partition key `<session_key>:<driver_number>` for per-driver ordering."""
    s_key = _to_python_scalar(session_key)
    d_num = _to_python_scalar(driver_number)
    if s_key is None or d_num is None:
        raise ValueError("session_key and driver_number are required to build a message key")
    return f"{int(s_key)}:{int(d_num)}"


def build_event_id(session_key: Any, driver_number: Any, timestamp_iso: str) -> str:
    """Build a deterministic event identifier from session, driver, and source timestamp."""
    s_key = _to_python_scalar(session_key)
    d_num = _to_python_scalar(driver_number)
    if s_key is None or d_num is None:
        raise ValueError("session_key and driver_number are required to build an event_id")
    raw = f"{int(s_key)}:{int(d_num)}:{timestamp_iso}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def row_to_event(
    row: Mapping[str, Any],
    *,
    schema_version: str = EVENT_SCHEMA_VERSION,
) -> dict[str, Any]:
    """Convert a canonical telemetry record into a JSON-safe Kafka event dictionary.

    Underlying telemetry values are preserved unchanged, including nullable fields and
    known upstream sensor artifacts such as throttle_pct=104.0.
    """
    timestamp_iso = timestamp_to_iso_utc(row.get("timestamp"))
    session_key = _to_python_scalar(row.get("session_key"))
    meeting_key = _to_python_scalar(row.get("meeting_key"))
    driver_number = _to_python_scalar(row.get("driver_number"))
    source = _to_python_scalar(row.get("source"))

    event: dict[str, Any] = {
        "event_id": build_event_id(session_key, driver_number, timestamp_iso),
        "schema_version": schema_version,
        "timestamp": timestamp_iso,
        "session_key": int(session_key) if session_key is not None else None,
        "meeting_key": int(meeting_key) if meeting_key is not None else None,
        "driver_number": int(driver_number) if driver_number is not None else None,
        "speed_kph": _to_python_scalar(row.get("speed_kph")),
        "rpm": _to_python_scalar(row.get("rpm")),
        "gear": _to_python_scalar(row.get("gear")),
        "throttle_pct": _to_python_scalar(row.get("throttle_pct")),
        "brake_pressed": _to_python_scalar(row.get("brake_pressed")),
        "drs_status": _to_python_scalar(row.get("drs_status")),
        "source": source,
    }

    errors = validate_event(event)
    if errors:
        raise ValueError(f"Invalid telemetry event: {'; '.join(errors)}")
    return event


def _is_int_or_none(value: Any) -> bool:
    return value is None or (isinstance(value, int) and not isinstance(value, bool))


def _is_number_or_none(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))
    return False


def validate_event(event: Any) -> list[str]:
    """Validate an event dictionary and return a list of human-readable errors."""
    if not isinstance(event, dict):
        return [f"Event must be a JSON object, got {type(event).__name__}"]

    errors: list[str] = []
    missing = [field for field in EVENT_FIELDS if field not in event]
    if missing:
        errors.append(f"Missing required fields: {missing}")

    if not isinstance(event.get("event_id"), str) or not event["event_id"].strip():
        errors.append("event_id must be a non-empty string")
    if not isinstance(event.get("schema_version"), str) or not event["schema_version"].strip():
        errors.append("schema_version must be a non-empty string")

    try:
        timestamp_to_iso_utc(event.get("timestamp"))
    except ValueError as exc:
        errors.append(str(exc))

    for required_int in ("session_key", "driver_number"):
        val = event.get(required_int)
        if not isinstance(val, int) or isinstance(val, bool):
            errors.append(f"{required_int} must be an integer")

    if not _is_int_or_none(event.get("meeting_key")):
        errors.append("meeting_key must be an integer or null")
    if not _is_number_or_none(event.get("speed_kph")):
        errors.append("speed_kph must be a finite number or null")
    if not _is_int_or_none(event.get("rpm")):
        errors.append("rpm must be an integer or null")
    if not _is_int_or_none(event.get("gear")):
        errors.append("gear must be an integer or null")
    if not _is_number_or_none(event.get("throttle_pct")):
        errors.append("throttle_pct must be a finite number or null")
    if event.get("brake_pressed") is not None and not isinstance(event.get("brake_pressed"), bool):
        errors.append("brake_pressed must be a boolean or null")
    if not _is_int_or_none(event.get("drs_status")):
        errors.append("drs_status must be an integer or null")
    if not isinstance(event.get("source"), str) or not event["source"].strip():
        errors.append("source must be a non-empty string")

    return errors


def serialize_event(event: dict[str, Any]) -> bytes:
    """Validate and encode a telemetry event as UTF-8 JSON without NaN or Infinity."""
    errors = validate_event(event)
    if errors:
        raise ValueError(f"Cannot serialize invalid event: {'; '.join(errors)}")
    return json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")


def deserialize_event(payload: bytes | str) -> dict[str, Any]:
    """Decode UTF-8 JSON bytes or text into an event dict, rejecting NaN/Infinity."""
    if isinstance(payload, bytes):
        text = payload.decode("utf-8")
    elif isinstance(payload, str):
        text = payload
    else:
        raise ValueError(f"Unsupported event payload type: {type(payload).__name__}")

    parsed = json.loads(text, parse_constant=_reject_non_finite_json_constant)
    if not isinstance(parsed, dict):
        raise ValueError(f"Decoded event must be a JSON object, got {type(parsed).__name__}")
    return parsed

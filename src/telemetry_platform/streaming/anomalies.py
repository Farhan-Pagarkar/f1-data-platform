"""Rule-based telemetry anomaly detection, event enrichment, and dead-letter payloads."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from telemetry_platform.streaming.events import EVENT_SCHEMA_VERSION

SUPPORTED_SCHEMA_VERSIONS: frozenset[str] = frozenset({EVENT_SCHEMA_VERSION})

MIN_GEAR = 0
MAX_GEAR = 8
MIN_THROTTLE_PCT = 0.0
MAX_THROTTLE_PCT = 100.0


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def serialize_json_message(payload: dict[str, Any]) -> bytes:
    """Serialize a dictionary as compact UTF-8 JSON without NaN or Infinity."""
    return json.dumps(payload, allow_nan=False, separators=(",", ":")).encode("utf-8")


def build_anomaly_id(event_id: str, rule_id: str) -> str:
    """Build a deterministic anomaly ID from the source event ID and rule ID."""
    return hashlib.sha256(f"{event_id}:{rule_id}".encode("utf-8")).hexdigest()


def build_dead_letter_id(original_topic: str, original_partition: int, original_offset: int) -> str:
    """Build a deterministic dead-letter ID from the original Kafka coordinates."""
    raw = f"{original_topic}:{original_partition}:{original_offset}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def check_signal_anomalies(
    event: dict[str, Any],
    *,
    detected_at: str | None = None,
) -> list[dict[str, Any]]:
    """Evaluate range rules on a structurally valid telemetry event without modifying it."""
    timestamp_detected = detected_at or _utc_now_iso()
    anomalies: list[dict[str, Any]] = []

    def _add(
        rule_id: str,
        severity: str,
        observed_value: Any,
        expected_range: dict[str, Any],
        description: str,
    ) -> None:
        anomalies.append(
            {
                "anomaly_id": build_anomaly_id(event["event_id"], rule_id),
                "event_id": event["event_id"],
                "session_key": event["session_key"],
                "driver_number": event["driver_number"],
                "timestamp": event["timestamp"],
                "rule_id": rule_id,
                "severity": severity,
                "observed_value": observed_value,
                "expected_range": expected_range,
                "detected_at": timestamp_detected,
                "description": description,
            }
        )

    speed = event.get("speed_kph")
    if speed is not None and speed < 0:
        _add(
            "NEGATIVE_SPEED",
            "error",
            speed,
            {"min": 0},
            "speed_kph is negative, which is physically invalid.",
        )

    rpm = event.get("rpm")
    if rpm is not None and rpm < 0:
        _add(
            "NEGATIVE_RPM",
            "error",
            rpm,
            {"min": 0},
            "rpm is negative, which is physically invalid.",
        )

    gear = event.get("gear")
    if gear is not None and (gear < MIN_GEAR or gear > MAX_GEAR):
        _add(
            "GEAR_OUT_OF_RANGE",
            "warning",
            gear,
            {"min": MIN_GEAR, "max": MAX_GEAR},
            f"gear is outside expected range [{MIN_GEAR}, {MAX_GEAR}].",
        )

    throttle = event.get("throttle_pct")
    if throttle is not None and (throttle < MIN_THROTTLE_PCT or throttle > MAX_THROTTLE_PCT):
        _add(
            "THROTTLE_OUT_OF_RANGE",
            "warning",
            throttle,
            {"min": int(MIN_THROTTLE_PCT), "max": int(MAX_THROTTLE_PCT)},
            f"throttle_pct is outside expected range [{MIN_THROTTLE_PCT:g}, {MAX_THROTTLE_PCT:g}].",
        )

    return anomalies


def enrich_processed_event(
    event: dict[str, Any],
    anomalies: list[dict[str, Any]],
    *,
    processed_at: str | None = None,
) -> dict[str, Any]:
    """Return a copy of the source event enriched with quality metadata."""
    flags = list(dict.fromkeys(item["rule_id"] for item in anomalies))
    if any(item["severity"] == "error" for item in anomalies):
        quality_status = "error"
    elif anomalies:
        quality_status = "warning"
    else:
        quality_status = "ok"

    return {
        **event,
        "quality_status": quality_status,
        "quality_flags": flags,
        "processed_at": processed_at or _utc_now_iso(),
    }


def build_dead_letter_event(
    *,
    original_topic: str,
    original_partition: int,
    original_offset: int,
    original_key: str | None,
    original_payload: str,
    error_category: str,
    error_details: list[str],
    received_at: str | None = None,
) -> dict[str, Any]:
    """Build a dead-letter record preserving original Kafka metadata and raw payload."""
    return {
        "dead_letter_id": build_dead_letter_id(
            original_topic,
            original_partition,
            original_offset,
        ),
        "original_topic": original_topic,
        "original_partition": int(original_partition),
        "original_offset": int(original_offset),
        "original_key": original_key,
        "original_payload": original_payload,
        "error_category": error_category,
        "error_details": list(error_details),
        "received_at": received_at or _utc_now_iso(),
    }

"""Unit tests for rule-based telemetry anomaly detection and enrichment."""

from telemetry_platform.streaming import (
    build_anomaly_id,
    build_dead_letter_event,
    build_dead_letter_id,
    check_signal_anomalies,
    enrich_processed_event,
)


def _valid_event(**overrides) -> dict:
    base = {
        "event_id": "evt-1",
        "schema_version": "1.0.0",
        "timestamp": "2024-03-02T15:19:42.832000+00:00",
        "session_key": 9472,
        "meeting_key": 1229,
        "driver_number": 2,
        "speed_kph": 287.0,
        "rpm": 11500,
        "gear": 7,
        "throttle_pct": 100.0,
        "brake_pressed": False,
        "drs_status": 12,
        "source": "openf1",
    }
    base.update(overrides)
    return base


def test_clean_event_produces_no_anomalies_and_ok_status() -> None:
    event = _valid_event()
    anomalies = check_signal_anomalies(event, detected_at="2026-12-29T12:00:00+00:00")
    processed = enrich_processed_event(event, anomalies, processed_at="2026-12-29T12:00:00+00:00")

    assert anomalies == []
    assert processed["quality_status"] == "ok"
    assert processed["quality_flags"] == []
    assert processed["meeting_key"] == 1229
    assert processed["processed_at"] == "2026-12-29T12:00:00+00:00"


def test_bahrain_throttle_104_and_gear_warnings_preserve_original_values() -> None:
    throttle_event = _valid_event(driver_number=1, throttle_pct=104.0)
    throttle_anoms = check_signal_anomalies(throttle_event, detected_at="2026-12-29T12:00:00+00:00")
    throttle_proc = enrich_processed_event(throttle_event, throttle_anoms, processed_at="2026-12-29T12:00:00+00:00")

    assert len(throttle_anoms) == 1
    assert throttle_anoms[0]["rule_id"] == "THROTTLE_OUT_OF_RANGE"
    assert throttle_anoms[0]["severity"] == "warning"
    assert throttle_anoms[0]["observed_value"] == 104.0
    assert throttle_anoms[0]["anomaly_id"] == build_anomaly_id("evt-1", "THROTTLE_OUT_OF_RANGE")
    assert throttle_proc["throttle_pct"] == 104.0
    assert throttle_proc["quality_status"] == "warning"
    assert throttle_proc["quality_flags"] == ["THROTTLE_OUT_OF_RANGE"]

    for gear_val in (9, 75):
        gear_event = _valid_event(event_id=f"evt-g-{gear_val}", driver_number=2, gear=gear_val)
        gear_anoms = check_signal_anomalies(gear_event)
        assert len(gear_anoms) == 1
        assert gear_anoms[0]["rule_id"] == "GEAR_OUT_OF_RANGE"
        assert gear_anoms[0]["observed_value"] == gear_val
        assert gear_event["gear"] == gear_val


def test_multiple_anomalies_and_error_severity_for_negative_speed_or_rpm() -> None:
    event = _valid_event(speed_kph=-5.0, rpm=-100, gear=10, throttle_pct=104.0)
    anomalies = check_signal_anomalies(event)
    processed = enrich_processed_event(event, anomalies)

    rules = [a["rule_id"] for a in anomalies]
    assert rules == ["NEGATIVE_SPEED", "NEGATIVE_RPM", "GEAR_OUT_OF_RANGE", "THROTTLE_OUT_OF_RANGE"]
    assert processed["quality_status"] == "error"
    assert processed["quality_flags"] == rules
    assert processed["speed_kph"] == -5.0
    assert processed["rpm"] == -100


def test_deterministic_ids_and_dead_letter_payload() -> None:
    assert build_anomaly_id("e1", "THROTTLE_OUT_OF_RANGE") == build_anomaly_id(
        "e1", "THROTTLE_OUT_OF_RANGE"
    )
    assert build_anomaly_id("e1", "THROTTLE_OUT_OF_RANGE") != build_anomaly_id(
        "e1", "GEAR_OUT_OF_RANGE"
    )

    dlq = build_dead_letter_event(
        original_topic="f1.telemetry.raw",
        original_partition=2,
        original_offset=41,
        original_key="9472:2",
        original_payload="{bad",
        error_category="malformed_json",
        error_details=["Expecting property name"],
        received_at="2026-12-29T12:00:00+00:00",
    )
    assert dlq["dead_letter_id"] == build_dead_letter_id("f1.telemetry.raw", 2, 41)
    assert dlq["original_payload"] == "{bad"
    assert dlq["error_category"] == "malformed_json"

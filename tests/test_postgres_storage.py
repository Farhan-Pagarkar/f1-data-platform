"""Unit tests for PostgreSQL schema SQL, config loading, and idempotent inserts."""

from typing import Any

import pytest

from telemetry_platform.storage import (
    INSERT_ANOMALY_SQL,
    INSERT_DEAD_LETTER_SQL,
    INSERT_TELEMETRY_EVENT_SQL,
    PostgresConfig,
    SCHEMA_SQL,
    init_database,
    insert_dead_letter,
    insert_telemetry_anomaly,
    insert_telemetry_event,
    load_postgres_config,
)


class _FakeCursor:
    def __init__(self, rowcount: int = 1) -> None:
        self.rowcount = rowcount
        self.executed: list[tuple[str, Any]] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))


class _FakeConnection:
    def __init__(self, *, fail_on_execute: bool = False) -> None:
        self.cur = _FakeCursor()
        self.fail_on_execute = fail_on_execute
        self.committed = 0
        self.rolled_back = 0
        self.closed = False

    def cursor(self) -> Any:
        if self.fail_on_execute:
            class _FailCursor(_FakeCursor):
                def execute(self, sql: str, params: Any = None) -> None:
                    raise RuntimeError("db error")
            return _FailCursor()
        return self.cur

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1

    def close(self) -> None:
        self.closed = True


def test_postgres_config_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "pg-host")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "f1_test")
    monkeypatch.setenv("POSTGRES_USER", "tester")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret_placeholder")
    monkeypatch.setenv("POSTGRES_CONNECT_TIMEOUT", "15")

    cfg = load_postgres_config()
    assert cfg.host == "pg-host"
    assert cfg.port == 5433
    assert cfg.dbname == "f1_test"
    assert cfg.user == "tester"
    assert cfg.connect_timeout == 15


def test_schema_sql_is_idempotent_and_contains_tables_and_indexes() -> None:
    assert "DROP TABLE" not in SCHEMA_SQL.upper()
    assert "CREATE TABLE IF NOT EXISTS telemetry_events" in SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS telemetry_anomalies" in SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS telemetry_dead_letters" in SCHEMA_SQL
    for idx_name in (
        "idx_telemetry_events_session_key",
        "idx_telemetry_events_driver_number",
        "idx_telemetry_events_timestamp",
        "idx_telemetry_anomalies_session_key",
        "idx_telemetry_anomalies_driver_number",
        "idx_telemetry_anomalies_timestamp",
        "idx_telemetry_anomalies_rule_id",
        "idx_telemetry_anomalies_severity",
    ):
        assert idx_name in SCHEMA_SQL

    assert "ON CONFLICT (event_id) DO NOTHING" in INSERT_TELEMETRY_EVENT_SQL
    assert "ON CONFLICT (anomaly_id) DO NOTHING" in INSERT_ANOMALY_SQL
    assert "ON CONFLICT (dead_letter_id) DO NOTHING" in INSERT_DEAD_LETTER_SQL


def test_init_database_commits_or_rolls_back() -> None:
    conn = _FakeConnection()
    init_database(PostgresConfig(), connection=conn)
    assert conn.committed == 1
    assert conn.rolled_back == 0
    assert conn.cur.executed[0][0] == SCHEMA_SQL

    bad_conn = _FakeConnection(fail_on_execute=True)
    with pytest.raises(RuntimeError, match="db error"):
        init_database(PostgresConfig(), connection=bad_conn)
    assert bad_conn.rolled_back == 1


def test_insert_helpers_handle_new_and_duplicate_rows() -> None:
    event = {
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
    anomaly = {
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
    dead_letter = {
        "dead_letter_id": "dlq-1",
        "original_topic": "f1.telemetry.raw",
        "original_partition": 0,
        "original_offset": 12,
        "original_key": "9472:1",
        "original_payload": "{bad",
        "error_category": "malformed_json",
        "error_details": ["decode error"],
        "received_at": "2026-12-29T12:00:00+00:00",
    }

    cur_new = _FakeCursor(rowcount=1)
    assert insert_telemetry_event(cur_new, event) is True
    assert insert_telemetry_anomaly(cur_new, anomaly) is True
    assert insert_dead_letter(cur_new, dead_letter) is True

    cur_dup = _FakeCursor(rowcount=0)
    assert insert_telemetry_event(cur_dup, event) is False
    assert insert_telemetry_anomaly(cur_dup, anomaly) is False
    assert insert_dead_letter(cur_dup, dead_letter) is False

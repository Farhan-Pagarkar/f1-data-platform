"""PostgreSQL configuration, idempotent schema initialization, and parameterized inserts."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from typing import Any

from dotenv import load_dotenv

logger = logging.getLogger(__name__)

DEFAULT_PG_HOST = "localhost"
DEFAULT_PG_PORT = 5432
DEFAULT_PG_DB = "f1_telemetry"
DEFAULT_PG_USER = "f1_user"
DEFAULT_PG_PASSWORD = "local_dev_only"
DEFAULT_PG_CONNECT_TIMEOUT = 10

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS telemetry_events (
    event_id TEXT PRIMARY KEY,
    session_key BIGINT NOT NULL,
    meeting_key BIGINT,
    driver_number INTEGER NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    speed_kph DOUBLE PRECISION,
    rpm INTEGER,
    gear INTEGER,
    throttle_pct DOUBLE PRECISION,
    brake_pressed BOOLEAN,
    drs_status INTEGER,
    source TEXT NOT NULL,
    quality_status TEXT NOT NULL,
    quality_flags JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_events_session_key
    ON telemetry_events (session_key);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_driver_number
    ON telemetry_events (driver_number);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_timestamp
    ON telemetry_events (timestamp);

CREATE TABLE IF NOT EXISTS telemetry_anomalies (
    anomaly_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    session_key BIGINT NOT NULL,
    driver_number INTEGER NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    rule_id TEXT NOT NULL,
    severity TEXT NOT NULL,
    observed_value JSONB,
    expected_range JSONB,
    detected_at TIMESTAMPTZ NOT NULL,
    description TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_anomalies_session_key
    ON telemetry_anomalies (session_key);
CREATE INDEX IF NOT EXISTS idx_telemetry_anomalies_driver_number
    ON telemetry_anomalies (driver_number);
CREATE INDEX IF NOT EXISTS idx_telemetry_anomalies_timestamp
    ON telemetry_anomalies (timestamp);
CREATE INDEX IF NOT EXISTS idx_telemetry_anomalies_rule_id
    ON telemetry_anomalies (rule_id);
CREATE INDEX IF NOT EXISTS idx_telemetry_anomalies_severity
    ON telemetry_anomalies (severity);

CREATE TABLE IF NOT EXISTS telemetry_dead_letters (
    dead_letter_id TEXT PRIMARY KEY,
    original_topic TEXT NOT NULL,
    original_partition INTEGER NOT NULL,
    original_offset BIGINT NOT NULL,
    original_key TEXT,
    original_payload TEXT NOT NULL,
    error_category TEXT NOT NULL,
    error_details JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_dead_letters_origin
    ON telemetry_dead_letters (original_topic, original_partition, original_offset);
CREATE INDEX IF NOT EXISTS idx_telemetry_dead_letters_received_at
    ON telemetry_dead_letters (received_at);
"""

INSERT_TELEMETRY_EVENT_SQL = """
INSERT INTO telemetry_events (
    event_id,
    session_key,
    meeting_key,
    driver_number,
    timestamp,
    speed_kph,
    rpm,
    gear,
    throttle_pct,
    brake_pressed,
    drs_status,
    source,
    quality_status,
    quality_flags,
    processed_at,
    payload
) VALUES (
    %(event_id)s,
    %(session_key)s,
    %(meeting_key)s,
    %(driver_number)s,
    %(timestamp)s,
    %(speed_kph)s,
    %(rpm)s,
    %(gear)s,
    %(throttle_pct)s,
    %(brake_pressed)s,
    %(drs_status)s,
    %(source)s,
    %(quality_status)s,
    %(quality_flags)s::jsonb,
    %(processed_at)s,
    %(payload)s::jsonb
)
ON CONFLICT (event_id) DO NOTHING
"""

INSERT_ANOMALY_SQL = """
INSERT INTO telemetry_anomalies (
    anomaly_id,
    event_id,
    session_key,
    driver_number,
    timestamp,
    rule_id,
    severity,
    observed_value,
    expected_range,
    detected_at,
    description
) VALUES (
    %(anomaly_id)s,
    %(event_id)s,
    %(session_key)s,
    %(driver_number)s,
    %(timestamp)s,
    %(rule_id)s,
    %(severity)s,
    %(observed_value)s::jsonb,
    %(expected_range)s::jsonb,
    %(detected_at)s,
    %(description)s
)
ON CONFLICT (anomaly_id) DO NOTHING
"""

INSERT_DEAD_LETTER_SQL = """
INSERT INTO telemetry_dead_letters (
    dead_letter_id,
    original_topic,
    original_partition,
    original_offset,
    original_key,
    original_payload,
    error_category,
    error_details,
    received_at
) VALUES (
    %(dead_letter_id)s,
    %(original_topic)s,
    %(original_partition)s,
    %(original_offset)s,
    %(original_key)s,
    %(original_payload)s,
    %(error_category)s,
    %(error_details)s::jsonb,
    %(received_at)s
)
ON CONFLICT (dead_letter_id) DO NOTHING
"""


@dataclass(frozen=True)
class PostgresConfig:
    """Connection configuration for PostgreSQL storage."""

    host: str = DEFAULT_PG_HOST
    port: int = DEFAULT_PG_PORT
    dbname: str = DEFAULT_PG_DB
    user: str = DEFAULT_PG_USER
    password: str = DEFAULT_PG_PASSWORD
    connect_timeout: int = DEFAULT_PG_CONNECT_TIMEOUT

    def __post_init__(self) -> None:
        if not self.host or not self.host.strip():
            raise ValueError("host must be a non-empty string")
        if self.port <= 0 or self.port > 65535:
            raise ValueError(f"port must be in 1..65535, got {self.port}")
        if not self.dbname or not self.dbname.strip():
            raise ValueError("dbname must be a non-empty string")
        if not self.user or not self.user.strip():
            raise ValueError("user must be a non-empty string")
        if self.connect_timeout <= 0:
            raise ValueError(f"connect_timeout must be > 0, got {self.connect_timeout}")

        object.__setattr__(self, "host", self.host.strip())
        object.__setattr__(self, "dbname", self.dbname.strip())
        object.__setattr__(self, "user", self.user.strip())

    def to_conninfo_kwargs(self) -> dict[str, Any]:
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
            "connect_timeout": self.connect_timeout,
        }


def load_postgres_config(
    *,
    host: str | None = None,
    port: int | None = None,
    dbname: str | None = None,
    user: str | None = None,
    password: str | None = None,
    connect_timeout: int | None = None,
    dotenv_path: str | None = None,
) -> PostgresConfig:
    """Build PostgresConfig from explicit args, environment variables, and local defaults."""
    load_dotenv(dotenv_path=dotenv_path)
    return PostgresConfig(
        host=host or os.getenv("POSTGRES_HOST", DEFAULT_PG_HOST),
        port=port if port is not None else int(os.getenv("POSTGRES_PORT", str(DEFAULT_PG_PORT))),
        dbname=dbname or os.getenv("POSTGRES_DB", DEFAULT_PG_DB),
        user=user or os.getenv("POSTGRES_USER", DEFAULT_PG_USER),
        password=password
        if password is not None
        else os.getenv("POSTGRES_PASSWORD", DEFAULT_PG_PASSWORD),
        connect_timeout=connect_timeout
        if connect_timeout is not None
        else int(os.getenv("POSTGRES_CONNECT_TIMEOUT", str(DEFAULT_PG_CONNECT_TIMEOUT))),
    )


def connect_postgres(config: PostgresConfig) -> Any:
    """Open a psycopg 3 connection with autocommit disabled for explicit transactions."""
    import psycopg

    return psycopg.connect(**config.to_conninfo_kwargs(), autocommit=False)


def init_database(config: PostgresConfig, *, connection: Any = None) -> None:
    """Create tables and indexes if missing without dropping existing data."""
    owns_conn = connection is None
    conn = connection if connection is not None else connect_postgres(config)
    try:
        with conn.cursor() as cur:
            cur.execute(SCHEMA_SQL)
        conn.commit()
        logger.info("Initialized PostgreSQL schema on %s:%d/%s", config.host, config.port, config.dbname)
    except Exception:
        conn.rollback()
        raise
    finally:
        if owns_conn:
            conn.close()


def _to_json_param(value: Any) -> str:
    return json.dumps(value, allow_nan=False)


def insert_telemetry_event(cursor: Any, event: dict[str, Any]) -> bool:
    """Insert a processed telemetry event idempotently; return True if newly inserted."""
    required = (
        "event_id",
        "session_key",
        "driver_number",
        "timestamp",
        "source",
        "quality_status",
        "quality_flags",
        "processed_at",
    )
    missing = [key for key in required if key not in event or event[key] is None]
    if missing:
        raise ValueError(f"Processed telemetry event missing required fields: {missing}")

    params = {
        "event_id": event["event_id"],
        "session_key": event["session_key"],
        "meeting_key": event.get("meeting_key"),
        "driver_number": event["driver_number"],
        "timestamp": event["timestamp"],
        "speed_kph": event.get("speed_kph"),
        "rpm": event.get("rpm"),
        "gear": event.get("gear"),
        "throttle_pct": event.get("throttle_pct"),
        "brake_pressed": event.get("brake_pressed"),
        "drs_status": event.get("drs_status"),
        "source": event["source"],
        "quality_status": event["quality_status"],
        "quality_flags": _to_json_param(event["quality_flags"]),
        "processed_at": event["processed_at"],
        "payload": _to_json_param(event),
    }
    cursor.execute(INSERT_TELEMETRY_EVENT_SQL, params)
    return bool(getattr(cursor, "rowcount", 0) > 0)


def insert_telemetry_anomaly(cursor: Any, anomaly: dict[str, Any]) -> bool:
    """Insert an anomaly event idempotently; return True if newly inserted."""
    required = (
        "anomaly_id",
        "event_id",
        "session_key",
        "driver_number",
        "timestamp",
        "rule_id",
        "severity",
        "detected_at",
        "description",
    )
    missing = [key for key in required if key not in anomaly or anomaly[key] is None]
    if missing:
        raise ValueError(f"Anomaly event missing required fields: {missing}")

    params = {
        "anomaly_id": anomaly["anomaly_id"],
        "event_id": anomaly["event_id"],
        "session_key": anomaly["session_key"],
        "driver_number": anomaly["driver_number"],
        "timestamp": anomaly["timestamp"],
        "rule_id": anomaly["rule_id"],
        "severity": anomaly["severity"],
        "observed_value": _to_json_param(anomaly.get("observed_value")),
        "expected_range": _to_json_param(anomaly.get("expected_range")),
        "detected_at": anomaly["detected_at"],
        "description": anomaly["description"],
    }
    cursor.execute(INSERT_ANOMALY_SQL, params)
    return bool(getattr(cursor, "rowcount", 0) > 0)


def insert_dead_letter(cursor: Any, dead_letter: dict[str, Any]) -> bool:
    """Insert a dead-letter record idempotently; return True if newly inserted."""
    required = (
        "dead_letter_id",
        "original_topic",
        "original_partition",
        "original_offset",
        "original_payload",
        "error_category",
        "error_details",
        "received_at",
    )
    missing = [key for key in required if key not in dead_letter or dead_letter[key] is None]
    if missing:
        raise ValueError(f"Dead-letter event missing required fields: {missing}")

    params = {
        "dead_letter_id": dead_letter["dead_letter_id"],
        "original_topic": dead_letter["original_topic"],
        "original_partition": int(dead_letter["original_partition"]),
        "original_offset": int(dead_letter["original_offset"]),
        "original_key": dead_letter.get("original_key"),
        "original_payload": dead_letter["original_payload"],
        "error_category": dead_letter["error_category"],
        "error_details": _to_json_param(dead_letter["error_details"]),
        "received_at": dead_letter["received_at"],
    }
    cursor.execute(INSERT_DEAD_LETTER_SQL, params)
    return bool(getattr(cursor, "rowcount", 0) > 0)

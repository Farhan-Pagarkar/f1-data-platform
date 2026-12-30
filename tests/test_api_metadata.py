"""Unit tests for session and driver metadata tables and Parquet loader."""

from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from telemetry_platform.storage import (
    PostgresConfig,
    SCHEMA_SQL,
    UPSERT_SESSION_DRIVER_SQL,
    UPSERT_SESSION_SQL,
    load_metadata_from_parquet,
    save_drivers_metadata,
    save_processed_telemetry,
    upsert_session_driver,
    upsert_session_metadata,
)


class _FakeCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))


class _FakeConn:
    def __init__(self) -> None:
        self.cur = _FakeCursor()
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> _FakeCursor:
        return self.cur

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


def test_metadata_schema_and_upsert_sql() -> None:
    assert "CREATE TABLE IF NOT EXISTS f1_sessions" in SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS f1_session_drivers" in SCHEMA_SQL
    assert "PRIMARY KEY (session_key, driver_number)" in SCHEMA_SQL
    assert "ON CONFLICT (session_key) DO UPDATE" in UPSERT_SESSION_SQL
    assert "ON CONFLICT (session_key, driver_number) DO UPDATE" in UPSERT_SESSION_DRIVER_SQL


def test_upsert_validates_required_identifiers() -> None:
    cur = _FakeCursor()
    with pytest.raises(ValueError, match="session_key"):
        upsert_session_metadata(cur, {"event_name": "Bahrain"})
    with pytest.raises(ValueError, match="session_key and driver_number"):
        upsert_session_driver(cur, {"session_key": 9472})


def test_load_metadata_from_parquet_handles_repeated_loads(tmp_path: Path) -> None:
    telemetry_df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                ["2024-03-02T15:00:00Z", "2024-03-02T16:30:00Z"],
                utc=True,
            ).as_unit("ns"),
            "session_key": pd.Series([9472, 9472], dtype="Int64"),
            "driver_number": pd.Series([1, 16], dtype="Int64"),
        }
    )
    drivers_df = pd.DataFrame(
        {
            "driver_number": pd.Series([1, 16], dtype="Int64"),
            "full_name": pd.Series(["Max VERSTAPPEN", "Charles LECLERC"], dtype="string"),
            "name_acronym": pd.Series(["VER", "LEC"], dtype="string"),
            "team_name": pd.Series(["Red Bull Racing", pd.NA], dtype="string"),
            "team_colour": pd.Series(["3671C6", pd.NA], dtype="string"),
            "session_key": pd.Series([9472, 9472], dtype="Int64"),
            "meeting_key": pd.Series([1229, 1229], dtype="Int64"),
        }
    )
    meta = {
        "season": "2024",
        "event": "Bahrain Grand Prix",
        "session": "R",
        "source": "openf1",
        "session_key": "9472",
        "meeting_key": "1229",
        "driver_count": "2",
    }
    t_path = save_processed_telemetry(telemetry_df, tmp_path, meta)
    d_path = save_drivers_metadata(drivers_df, tmp_path, meta)

    conn = _FakeConn()
    res1 = load_metadata_from_parquet(t_path, d_path, PostgresConfig(), connection=conn)
    res2 = load_metadata_from_parquet(t_path, d_path, PostgresConfig(), connection=conn)

    assert res1 == {"session_key": 9472, "drivers_loaded": 2}
    assert res2 == {"session_key": 9472, "drivers_loaded": 2}
    assert conn.commits == 2
    assert len(conn.cur.executed) == 6  # 2 * (1 session + 2 drivers)

    # Confirm missing optional driver values remain None instead of fabricated strings.
    second_driver_params = conn.cur.executed[2][1]
    assert second_driver_params["team_name"] is None
    assert second_driver_params["team_colour"] is None

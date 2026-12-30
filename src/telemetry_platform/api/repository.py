"""Parameterized PostgreSQL query functions kept separate from API route handlers."""

from __future__ import annotations

from datetime import datetime
from typing import Any

SESSION_SORT_COLUMNS: dict[str, str] = {
    "session_key": "session_key",
    "season": "season",
    "event_name": "event_name",
    "started_at": "started_at",
}


def check_database_health(conn: Any) -> bool:
    """Return True when PostgreSQL answers a trivial query."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        row = cur.fetchone()
        return row is not None and row[0] == 1


def _row_to_dict(cursor: Any, row: tuple[Any, ...]) -> dict[str, Any]:
    cols = [desc[0] for desc in cursor.description]
    return dict(zip(cols, row))


def list_sessions(
    conn: Any,
    *,
    season: int | None = None,
    event_name: str | None = None,
    sort_by: str = "started_at",
    sort_order: str = "desc",
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    """List session metadata with optional filtering, sorting, and offset pagination."""
    sort_col = SESSION_SORT_COLUMNS.get(sort_by)
    if sort_col is None:
        raise ValueError(f"Unsupported sort_by field: {sort_by!r}")
    direction = "ASC" if sort_order.lower() == "asc" else "DESC"

    clauses: list[str] = []
    params: list[Any] = []
    if season is not None:
        clauses.append("season = %s")
        params.append(season)
    if event_name is not None and event_name.strip():
        clauses.append("LOWER(event_name) LIKE LOWER(%s)")
        params.append(f"%{event_name.strip()}%")

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM f1_sessions {where_sql}", tuple(params))
        total_row = cur.fetchone()
        total = int(total_row[0]) if total_row else 0

        query = (
            "SELECT session_key, meeting_key, season, event_name, session_name, "
            "source, started_at, ended_at, driver_count, created_at "
            f"FROM f1_sessions {where_sql} "
            f"ORDER BY {sort_col} {direction} NULLS LAST, session_key DESC "
            "LIMIT %s OFFSET %s"
        )
        cur.execute(query, tuple(params + [limit, offset]))
        rows = [_row_to_dict(cur, row) for row in cur.fetchall()]

    return rows, total


def get_session(conn: Any, session_key: int) -> dict[str, Any] | None:
    """Return metadata for a single session, or None if not found."""
    sql = (
        "SELECT session_key, meeting_key, season, event_name, session_name, "
        "source, started_at, ended_at, driver_count, created_at "
        "FROM f1_sessions WHERE session_key = %s"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (session_key,))
        row = cur.fetchone()
        return _row_to_dict(cur, row) if row is not None else None


def list_session_drivers(conn: Any, session_key: int) -> list[dict[str, Any]]:
    """Return all drivers participating in a session ordered by driver_number."""
    sql = (
        "SELECT session_key, driver_number, full_name, name_acronym, team_name, team_colour "
        "FROM f1_session_drivers WHERE session_key = %s ORDER BY driver_number ASC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (session_key,))
        return [_row_to_dict(cur, row) for row in cur.fetchall()]


def query_telemetry(
    conn: Any,
    session_key: int,
    *,
    driver_number: int | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    quality_status: str | None = None,
    cursor: tuple[datetime, str] | None = None,
    limit: int = 200,
) -> tuple[list[dict[str, Any]], bool]:
    """Query telemetry events with indexed filtering and (timestamp, event_id) keyset paging."""
    clauses = ["session_key = %s"]
    params: list[Any] = [session_key]

    if driver_number is not None:
        clauses.append("driver_number = %s")
        params.append(driver_number)
    if start_time is not None:
        clauses.append("timestamp >= %s")
        params.append(start_time)
    if end_time is not None:
        clauses.append("timestamp <= %s")
        params.append(end_time)
    if quality_status is not None:
        clauses.append("quality_status = %s")
        params.append(quality_status)
    if cursor is not None:
        clauses.append("(timestamp, event_id) > (%s, %s)")
        params.extend([cursor[0], cursor[1]])

    sql = (
        "SELECT event_id, timestamp, driver_number, speed_kph, rpm, gear, "
        "throttle_pct, brake_pressed, drs_status, quality_status, quality_flags "
        f"FROM telemetry_events WHERE {' AND '.join(clauses)} "
        "ORDER BY timestamp ASC, event_id ASC "
        "LIMIT %s"
    )
    params.append(limit + 1)

    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows = [_row_to_dict(cur, row) for row in cur.fetchall()]

    has_more = len(rows) > limit
    return rows[:limit], has_more


def query_latest_telemetry(
    conn: Any,
    session_key: int,
    *,
    driver_number: int | None = None,
) -> list[dict[str, Any]]:
    """Return the latest recorded telemetry event per driver in a session."""
    clauses = ["session_key = %s"]
    params: list[Any] = [session_key]
    if driver_number is not None:
        clauses.append("driver_number = %s")
        params.append(driver_number)

    sql = (
        "SELECT DISTINCT ON (driver_number) "
        "event_id, timestamp, driver_number, speed_kph, rpm, gear, "
        "throttle_pct, brake_pressed, drs_status, quality_status, quality_flags "
        f"FROM telemetry_events WHERE {' AND '.join(clauses)} "
        "ORDER BY driver_number ASC, timestamp DESC, event_id DESC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return [_row_to_dict(cur, row) for row in cur.fetchall()]


def query_telemetry_summary(conn: Any, session_key: int) -> dict[str, Any]:
    """Compute session-level telemetry aggregates directly in SQL."""
    totals_sql = (
        "SELECT COUNT(*), COUNT(DISTINCT driver_number), MIN(timestamp), MAX(timestamp), "
        "AVG(speed_kph), MAX(speed_kph) "
        "FROM telemetry_events WHERE session_key = %s"
    )
    per_driver_sql = (
        "SELECT driver_number, COUNT(*) "
        "FROM telemetry_events WHERE session_key = %s "
        "GROUP BY driver_number ORDER BY driver_number ASC"
    )
    quality_sql = (
        "SELECT quality_status, COUNT(*) "
        "FROM telemetry_events WHERE session_key = %s "
        "GROUP BY quality_status ORDER BY quality_status ASC"
    )

    with conn.cursor() as cur:
        cur.execute(totals_sql, (session_key,))
        t_row = cur.fetchone() or (0, 0, None, None, None, None)

        cur.execute(per_driver_sql, (session_key,))
        events_per_driver = [
            {"driver_number": int(r[0]), "event_count": int(r[1])} for r in cur.fetchall()
        ]

        cur.execute(quality_sql, (session_key,))
        quality_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}

    return {
        "session_key": session_key,
        "total_events": int(t_row[0] or 0),
        "unique_drivers": int(t_row[1] or 0),
        "first_timestamp": t_row[2],
        "last_timestamp": t_row[3],
        "avg_speed_kph": round(float(t_row[4]), 3) if t_row[4] is not None else None,
        "max_speed_kph": round(float(t_row[5]), 3) if t_row[5] is not None else None,
        "events_per_driver": events_per_driver,
        "quality_status_counts": quality_counts,
    }


def query_anomalies(
    conn: Any,
    session_key: int,
    *,
    driver_number: int | None = None,
    rule_id: str | None = None,
    severity: str | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    cursor: tuple[datetime, str] | None = None,
    limit: int = 200,
) -> tuple[list[dict[str, Any]], bool]:
    """Query anomaly events with indexed filtering and (timestamp, anomaly_id) keyset paging."""
    clauses = ["session_key = %s"]
    params: list[Any] = [session_key]

    if driver_number is not None:
        clauses.append("driver_number = %s")
        params.append(driver_number)
    if rule_id is not None:
        clauses.append("rule_id = %s")
        params.append(rule_id)
    if severity is not None:
        clauses.append("severity = %s")
        params.append(severity)
    if start_time is not None:
        clauses.append("timestamp >= %s")
        params.append(start_time)
    if end_time is not None:
        clauses.append("timestamp <= %s")
        params.append(end_time)
    if cursor is not None:
        clauses.append("(timestamp, anomaly_id) > (%s, %s)")
        params.extend([cursor[0], cursor[1]])

    sql = (
        "SELECT anomaly_id, event_id, session_key, driver_number, timestamp, "
        "rule_id, severity, observed_value, expected_range, description "
        f"FROM telemetry_anomalies WHERE {' AND '.join(clauses)} "
        "ORDER BY timestamp ASC, anomaly_id ASC "
        "LIMIT %s"
    )
    params.append(limit + 1)

    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows = [_row_to_dict(cur, row) for row in cur.fetchall()]

    has_more = len(rows) > limit
    return rows[:limit], has_more


def query_anomalies_summary(conn: Any, session_key: int) -> dict[str, Any]:
    """Compute anomaly counts grouped by rule, severity, and driver."""
    total_sql = "SELECT COUNT(*) FROM telemetry_anomalies WHERE session_key = %s"
    by_rule_sql = (
        "SELECT rule_id, COUNT(*) FROM telemetry_anomalies "
        "WHERE session_key = %s GROUP BY rule_id ORDER BY COUNT(*) DESC, rule_id ASC"
    )
    by_severity_sql = (
        "SELECT severity, COUNT(*) FROM telemetry_anomalies "
        "WHERE session_key = %s GROUP BY severity ORDER BY severity ASC"
    )
    by_driver_sql = (
        "SELECT driver_number, COUNT(*) FROM telemetry_anomalies "
        "WHERE session_key = %s GROUP BY driver_number ORDER BY driver_number ASC"
    )

    with conn.cursor() as cur:
        cur.execute(total_sql, (session_key,))
        total_row = cur.fetchone()
        total = int(total_row[0] or 0) if total_row else 0

        cur.execute(by_rule_sql, (session_key,))
        by_rule = [{"key": str(r[0]), "count": int(r[1])} for r in cur.fetchall()]

        cur.execute(by_severity_sql, (session_key,))
        by_severity = [{"key": str(r[0]), "count": int(r[1])} for r in cur.fetchall()]

        cur.execute(by_driver_sql, (session_key,))
        by_driver = [{"driver_number": int(r[0]), "count": int(r[1])} for r in cur.fetchall()]

    return {
        "session_key": session_key,
        "total_anomalies": total,
        "by_rule": by_rule,
        "by_severity": by_severity,
        "by_driver": by_driver,
    }

"""Offline unit tests for FastAPI REST endpoints, error handling, and OpenAPI."""

from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient

from telemetry_platform.api import ApiConfig, create_app
from telemetry_platform.api.broadcaster import TelemetryBroadcaster
from telemetry_platform.api.cursors import encode_cursor
from telemetry_platform.api.dependencies import get_db_connection
from telemetry_platform.api.routers import health as health_router
from telemetry_platform.api.routers import sessions as sessions_router
from telemetry_platform.api.routers import telemetry as telemetry_router
from telemetry_platform.api.routers import anomalies as anomalies_router


def _sample_session() -> dict[str, Any]:
    return {
        "session_key": 9472,
        "meeting_key": 1229,
        "season": 2024,
        "event_name": "Bahrain Grand Prix",
        "session_name": "R",
        "source": "openf1",
        "started_at": datetime(2024, 3, 2, 15, 0, 0, tzinfo=timezone.utc),
        "ended_at": datetime(2024, 3, 2, 16, 39, 15, tzinfo=timezone.utc),
        "driver_count": 20,
        "created_at": datetime(2026, 12, 30, 10, 0, 0, tzinfo=timezone.utc),
    }


def _sample_telemetry_row(event_id: str = "evt-1", driver: int = 1, speed: float = 300.0) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "timestamp": datetime(2024, 3, 2, 15, 1, 0, tzinfo=timezone.utc),
        "driver_number": driver,
        "speed_kph": speed,
        "rpm": 11500,
        "gear": 8,
        "throttle_pct": 100.0,
        "brake_pressed": False,
        "drs_status": 12,
        "quality_status": "ok",
        "quality_flags": [],
    }


def _sample_anomaly_row() -> dict[str, Any]:
    return {
        "anomaly_id": "anom-1",
        "event_id": "evt-1",
        "session_key": 9472,
        "driver_number": 2,
        "timestamp": datetime(2024, 3, 2, 15, 19, 42, tzinfo=timezone.utc),
        "rule_id": "GEAR_OUT_OF_RANGE",
        "severity": "warning",
        "observed_value": 9,
        "expected_range": {"min": 0, "max": 8},
        "description": "gear is outside expected range [0, 8].",
    }


def _make_client() -> tuple[TestClient, TelemetryBroadcaster]:
    cfg = ApiConfig(enable_websocket_kafka=False)
    broadcaster = TelemetryBroadcaster(cfg.kafka, enabled=False)
    app = create_app(cfg, broadcaster=broadcaster)
    app.dependency_overrides[get_db_connection] = lambda: object()
    return TestClient(app, raise_server_exceptions=False), broadcaster


def test_api_config_rejects_wildcard_cors() -> None:
    with pytest.raises(ValueError, match="Wildcard"):
        ApiConfig(cors_origins=("*",))


def test_health_endpoints_report_db_and_kafka_separately(monkeypatch: pytest.MonkeyPatch) -> None:
    client, broadcaster = _make_client()
    broadcaster.kafka_status = "unavailable"

    assert client.get("/health/live").status_code == 200

    monkeypatch.setattr(health_router, "connect_postgres", lambda cfg: type("C", (), {"close": lambda self: None})())
    monkeypatch.setattr(health_router, "check_database_health", lambda conn: True)
    resp_ok = client.get("/health/ready")
    assert resp_ok.status_code == 200
    assert resp_ok.json() == {
        "status": "ready",
        "database": "ok",
        "kafka_broadcaster": "unavailable",
    }

    def _db_down(cfg):
        raise RuntimeError("secret-password@internal-host")

    monkeypatch.setattr(health_router, "connect_postgres", _db_down)
    resp_down = client.get("/health/ready")
    assert resp_down.status_code == 503
    assert resp_down.json()["database"] == "unavailable"
    assert "secret-password" not in resp_down.text


def test_sessions_and_drivers_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _ = _make_client()
    monkeypatch.setattr(
        sessions_router,
        "list_sessions",
        lambda conn, **kw: ([_sample_session()], 1),
    )
    resp = client.get("/api/v1/sessions?season=2024&event_name=Bahrain&sort_by=season&sort_order=asc")
    assert resp.status_code == 200
    assert resp.json()["total"] == 1
    assert resp.json()["items"][0]["session_key"] == 9472

    monkeypatch.setattr(sessions_router, "get_session", lambda conn, sk: _sample_session() if sk == 9472 else None)
    assert client.get("/api/v1/sessions/9472").status_code == 200
    assert client.get("/api/v1/sessions/9999").status_code == 404

    monkeypatch.setattr(
        sessions_router,
        "list_session_drivers",
        lambda conn, sk: [
            {
                "session_key": 9472,
                "driver_number": 1,
                "full_name": "Max VERSTAPPEN",
                "name_acronym": "VER",
                "team_name": "Red Bull Racing",
                "team_colour": "3671C6",
            }
        ],
    )
    drivers_resp = client.get("/api/v1/sessions/9472/drivers")
    assert drivers_resp.status_code == 200
    assert drivers_resp.json()["items"][0]["name_acronym"] == "VER"
    assert client.get("/api/v1/sessions/9999/drivers").status_code == 404


def test_telemetry_endpoints_pagination_latest_and_summary(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _ = _make_client()
    monkeypatch.setattr(telemetry_router, "get_session", lambda conn, sk: _sample_session() if sk == 9472 else None)

    captured: dict[str, Any] = {}

    def _fake_query(conn, sk, **kw):
        captured.update(kw)
        return [_sample_telemetry_row("evt-2", 1, 305.0)], True

    monkeypatch.setattr(telemetry_router, "query_telemetry", _fake_query)
    cursor = encode_cursor(datetime(2024, 3, 2, 15, 0, 59, tzinfo=timezone.utc), "evt-1")
    resp = client.get(
        f"/api/v1/sessions/9472/telemetry?driver_number=1&quality_status=ok&limit=1&cursor={cursor}"
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["has_more"] is True
    assert body["next_cursor"] is not None
    assert captured["driver_number"] == 1
    assert captured["cursor"][1] == "evt-1"

    assert client.get("/api/v1/sessions/9472/telemetry?cursor=bad!!!").status_code == 400
    assert client.get("/api/v1/sessions/9472/telemetry?start_time=2024-03-02T15:00:00").status_code == 400
    assert (
        client.get(
            "/api/v1/sessions/9472/telemetry?start_time=2024-03-02T16:00:00Z&end_time=2024-03-02T15:00:00Z"
        ).status_code
        == 400
    )
    assert client.get("/api/v1/sessions/9472/telemetry?limit=5000").status_code == 422
    assert client.get("/api/v1/sessions/9999/telemetry").status_code == 404

    monkeypatch.setattr(
        telemetry_router,
        "query_latest_telemetry",
        lambda conn, sk, driver_number=None: [_sample_telemetry_row()] if driver_number in (None, 1) else [],
    )
    assert client.get("/api/v1/sessions/9472/telemetry/latest").status_code == 200
    assert client.get("/api/v1/sessions/9472/telemetry/latest?driver_number=99").status_code == 404

    monkeypatch.setattr(
        telemetry_router,
        "query_telemetry_summary",
        lambda conn, sk: {
            "session_key": sk,
            "total_events": 443940,
            "unique_drivers": 20,
            "first_timestamp": datetime(2024, 3, 2, 15, 0, 0, tzinfo=timezone.utc),
            "last_timestamp": datetime(2024, 3, 2, 16, 39, 15, tzinfo=timezone.utc),
            "avg_speed_kph": 191.031,
            "max_speed_kph": 324.0,
            "events_per_driver": [{"driver_number": 1, "event_count": 22197}],
            "quality_status_counts": {"ok": 442480, "warning": 1460},
        },
    )
    sum_resp = client.get("/api/v1/sessions/9472/telemetry/summary")
    assert sum_resp.status_code == 200
    assert sum_resp.json()["total_events"] == 443940


def test_anomalies_endpoints_and_db_error_redaction(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _ = _make_client()
    monkeypatch.setattr(anomalies_router, "get_session", lambda conn, sk: _sample_session())
    monkeypatch.setattr(
        anomalies_router,
        "query_anomalies",
        lambda conn, sk, **kw: ([_sample_anomaly_row()], False),
    )
    resp = client.get("/api/v1/sessions/9472/anomalies?rule_id=GEAR_OUT_OF_RANGE&severity=warning")
    assert resp.status_code == 200
    assert resp.json()["items"][0]["rule_id"] == "GEAR_OUT_OF_RANGE"

    monkeypatch.setattr(
        anomalies_router,
        "query_anomalies_summary",
        lambda conn, sk: {
            "session_key": sk,
            "total_anomalies": 1460,
            "by_rule": [{"key": "THROTTLE_OUT_OF_RANGE", "count": 1406}],
            "by_severity": [{"key": "warning", "count": 1460}],
            "by_driver": [{"driver_number": 2, "count": 54}],
        },
    )
    assert client.get("/api/v1/sessions/9472/anomalies/summary").status_code == 200

    # Verify DB exceptions return 503 without leaking SQL or credentials.
    class OperationalError(Exception):
        pass

    OperationalError.__module__ = "psycopg"

    def _boom(conn, **kw):
        raise OperationalError("SELECT * FROM f1_sessions password=supersecret")

    monkeypatch.setattr(sessions_router, "list_sessions", _boom)
    err_resp = client.get("/api/v1/sessions")
    assert err_resp.status_code == 503
    assert err_resp.json() == {"detail": "Database temporarily unavailable."}
    assert "supersecret" not in err_resp.text


def test_openapi_and_swagger_docs_generated() -> None:
    client, _ = _make_client()
    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    for expected in (
        "/health/live",
        "/health/ready",
        "/api/v1/sessions",
        "/api/v1/sessions/{session_key}",
        "/api/v1/sessions/{session_key}/drivers",
        "/api/v1/sessions/{session_key}/telemetry",
        "/api/v1/sessions/{session_key}/telemetry/latest",
        "/api/v1/sessions/{session_key}/telemetry/summary",
        "/api/v1/sessions/{session_key}/anomalies",
        "/api/v1/sessions/{session_key}/anomalies/summary",
        "/api/v1/ws/status",
    ):
        assert expected in paths
    assert client.get("/docs").status_code == 200

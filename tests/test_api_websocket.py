"""Offline unit tests for WebSocket live telemetry broadcasting and Kafka fallback."""

import asyncio
import time

from fastapi.testclient import TestClient

from telemetry_platform.api import ApiConfig, create_app
from telemetry_platform.api.broadcaster import TelemetryBroadcaster


def _sample_processed_event(session_key: int = 9472, driver_number: int = 1) -> dict:
    return {
        "event_id": f"evt-{session_key}-{driver_number}",
        "schema_version": "1.0.0",
        "timestamp": "2024-03-02T15:00:00.068000+00:00",
        "session_key": session_key,
        "meeting_key": 1229,
        "driver_number": driver_number,
        "speed_kph": 287.0,
        "rpm": 11500,
        "gear": 7,
        "throttle_pct": 104.0,
        "brake_pressed": False,
        "drs_status": 12,
        "source": "openf1",
        "quality_status": "warning",
        "quality_flags": ["THROTTLE_OUT_OF_RANGE"],
        "processed_at": "2026-12-30T10:00:00+00:00",
    }


def test_websocket_filtering_ping_pong_and_multiple_clients() -> None:
    cfg = ApiConfig(enable_websocket_kafka=False, ws_client_queue_size=10)
    broadcaster = TelemetryBroadcaster(cfg.kafka, enabled=False, client_queue_size=10)
    app = create_app(cfg, broadcaster=broadcaster)

    with TestClient(app) as client:
        with client.websocket_connect("/api/v1/ws/telemetry?session_key=9472&driver_number=1") as ws_ver:
            with client.websocket_connect("/api/v1/ws/telemetry?session_key=9472") as ws_all:
                # Ping/pong heartbeat check
                ws_ver.send_json({"type": "ping"})
                assert ws_ver.receive_json() == {"type": "pong"}

                # Unrelated session event must be ignored by both
                broadcaster.publish_event(_sample_processed_event(session_key=1111, driver_number=1))
                # Driver 16 event should reach ws_all only
                broadcaster.publish_event(_sample_processed_event(session_key=9472, driver_number=16))
                # Driver 1 event should reach both
                broadcaster.publish_event(_sample_processed_event(session_key=9472, driver_number=1))

                assert ws_ver.receive_json()["driver_number"] == 1
                assert ws_all.receive_json()["driver_number"] == 16
                assert ws_all.receive_json()["driver_number"] == 1

        status_resp = client.get("/api/v1/ws/status")
        assert status_resp.status_code == 200
        assert status_resp.json()["connected_clients"] == 0
        assert status_resp.json()["messages_broadcast"] == 3


def test_broadcaster_disconnects_slow_client_without_affecting_others() -> None:
    async def _run() -> None:
        cfg = ApiConfig(enable_websocket_kafka=False, ws_client_queue_size=1)
        broadcaster = TelemetryBroadcaster(cfg.kafka, enabled=False, client_queue_size=1)
        broadcaster.start(asyncio.get_running_loop())

        slow = broadcaster.register(session_key=9472, driver_number=1)
        fast = broadcaster.register(session_key=9472, driver_number=1)

        # Fill both queues, then drain only fast before second publish.
        broadcaster.publish_event(_sample_processed_event(9472, 1))
        await asyncio.sleep(0)
        assert fast.queue.get_nowait()["driver_number"] == 1

        broadcaster.publish_event(_sample_processed_event(9472, 1))
        await asyncio.sleep(0)

        assert broadcaster.slow_client_disconnects == 1
        assert fast.queue.get_nowait()["driver_number"] == 1
        assert slow.queue.get_nowait() is None
        broadcaster.stop()

    asyncio.run(_run())


def test_broadcaster_starts_gracefully_when_kafka_unavailable() -> None:
    def _failing_consumer(kafka_cfg):
        raise RuntimeError("broker unreachable")

    cfg = ApiConfig(enable_websocket_kafka=True)
    broadcaster = TelemetryBroadcaster(
        cfg.kafka,
        enabled=True,
        consumer_factory=_failing_consumer,
    )
    app = create_app(cfg, broadcaster=broadcaster)

    with TestClient(app) as client:
        deadline = time.monotonic() + 2.0
        while broadcaster.kafka_status not in {"unavailable", "running"} and time.monotonic() < deadline:
            time.sleep(0.02)

        assert broadcaster.kafka_status == "unavailable"
        assert client.get("/health/live").status_code == 200
        status_resp = client.get("/api/v1/ws/status")
        assert status_resp.status_code == 200
        assert status_resp.json()["kafka_status"] == "unavailable"

    assert broadcaster.kafka_status == "stopped"

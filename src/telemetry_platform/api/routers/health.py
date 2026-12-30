"""Liveness and readiness health check endpoints."""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, Response, status

from telemetry_platform.api.broadcaster import TelemetryBroadcaster
from telemetry_platform.api.config import ApiConfig
from telemetry_platform.api.dependencies import get_api_config, get_broadcaster
from telemetry_platform.api.repository import check_database_health
from telemetry_platform.api.schemas import HealthLiveResponse, HealthReadyResponse
from telemetry_platform.storage.postgres import connect_postgres

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


@router.get("/health/live", response_model=HealthLiveResponse, summary="Liveness check")
def health_live() -> HealthLiveResponse:
    """Confirm the API process is running."""
    return HealthLiveResponse(status="ok")


@router.get(
    "/health/ready",
    response_model=HealthReadyResponse,
    summary="Readiness check",
    responses={503: {"model": HealthReadyResponse}},
)
def health_ready(
    response: Response,
    config: ApiConfig = Depends(get_api_config),
    broadcaster: TelemetryBroadcaster = Depends(get_broadcaster),
) -> HealthReadyResponse:
    """Check PostgreSQL connectivity and report Kafka broadcaster status separately.

    A Kafka outage does not fail readiness for historical REST endpoints.
    """
    db_ok = False
    conn = None
    try:
        conn = connect_postgres(config.postgres)
        db_ok = check_database_health(conn)
    except Exception as exc:
        logger.warning("Readiness database check failed: %s", exc)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    kafka_state = broadcaster.status_snapshot()["kafka_status"]
    if not db_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return HealthReadyResponse(
            status="unavailable",
            database="unavailable",
            kafka_broadcaster=kafka_state,
        )

    return HealthReadyResponse(
        status="ready",
        database="ok",
        kafka_broadcaster=kafka_state,
    )

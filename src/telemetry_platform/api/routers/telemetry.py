"""Historical telemetry query, latest snapshot, and summary endpoints."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status

from telemetry_platform.api.cursors import decode_cursor, encode_cursor
from telemetry_platform.api.dependencies import get_db_connection
from telemetry_platform.api.repository import (
    get_session,
    query_latest_telemetry,
    query_telemetry,
    query_telemetry_summary,
)
from telemetry_platform.api.schemas import (
    ErrorResponse,
    LatestTelemetryResponse,
    TelemetryPageResponse,
    TelemetryRecordResponse,
    TelemetrySummaryResponse,
)

router = APIRouter(prefix="/api/v1/sessions/{session_key}/telemetry", tags=["telemetry"])

MAX_PAGE_SIZE = 1000


def _ensure_utc(value: datetime | None, label: str) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{label} must include a timezone offset (UTC recommended).",
        )
    return value.astimezone(timezone.utc)


def _require_session(conn: Any, session_key: int) -> None:
    if get_session(conn, session_key) is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_key} not found.",
        )


@router.get(
    "",
    response_model=TelemetryPageResponse,
    summary="Query session telemetry with cursor pagination",
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
def get_telemetry(
    session_key: int,
    driver_number: int | None = Query(None, ge=1, description="Filter by car number"),
    start_time: datetime | None = Query(None, description="Inclusive ISO-8601 timestamp with timezone"),
    end_time: datetime | None = Query(None, description="Inclusive ISO-8601 timestamp with timezone"),
    quality_status: Literal["ok", "warning", "error"] | None = Query(
        None, description="Filter by processing quality status"
    ),
    limit: int = Query(200, ge=1, le=MAX_PAGE_SIZE, description="Maximum events per page"),
    cursor: str | None = Query(None, description="Opaque pagination cursor from previous response"),
    conn: Any = Depends(get_db_connection),
) -> TelemetryPageResponse:
    _require_session(conn, session_key)

    start_utc = _ensure_utc(start_time, "start_time")
    end_utc = _ensure_utc(end_time, "end_time")
    if start_utc is not None and end_utc is not None and start_utc > end_utc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="start_time must be earlier than or equal to end_time.",
        )

    decoded_cursor = None
    if cursor is not None:
        try:
            decoded_cursor = decode_cursor(cursor)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc

    rows, has_more = query_telemetry(
        conn,
        session_key,
        driver_number=driver_number,
        start_time=start_utc,
        end_time=end_utc,
        quality_status=quality_status,
        cursor=decoded_cursor,
        limit=limit,
    )
    items = [TelemetryRecordResponse(**row) for row in rows]
    next_cursor = (
        encode_cursor(items[-1].timestamp, items[-1].event_id) if has_more and items else None
    )
    return TelemetryPageResponse(
        session_key=session_key,
        items=items,
        next_cursor=next_cursor,
        has_more=has_more,
        limit=limit,
    )


@router.get(
    "/latest",
    response_model=LatestTelemetryResponse,
    summary="Get latest telemetry per driver",
    responses={404: {"model": ErrorResponse}},
)
def get_latest_telemetry(
    session_key: int,
    driver_number: int | None = Query(None, ge=1, description="Filter to a single car number"),
    conn: Any = Depends(get_db_connection),
) -> LatestTelemetryResponse:
    _require_session(conn, session_key)
    rows = query_latest_telemetry(conn, session_key, driver_number=driver_number)
    if driver_number is not None and not rows:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No telemetry found for driver {driver_number} in session {session_key}.",
        )
    return LatestTelemetryResponse(
        session_key=session_key,
        items=[TelemetryRecordResponse(**row) for row in rows],
    )


@router.get(
    "/summary",
    response_model=TelemetrySummaryResponse,
    summary="Get session telemetry summary aggregates",
    responses={404: {"model": ErrorResponse}},
)
def get_telemetry_summary(
    session_key: int,
    conn: Any = Depends(get_db_connection),
) -> TelemetrySummaryResponse:
    _require_session(conn, session_key)
    summary = query_telemetry_summary(conn, session_key)
    return TelemetrySummaryResponse(**summary)

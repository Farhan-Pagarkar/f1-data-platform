"""Session and driver metadata REST endpoints."""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status

from telemetry_platform.api.dependencies import get_db_connection
from telemetry_platform.api.repository import (
    get_session,
    list_session_drivers,
    list_sessions,
)
from telemetry_platform.api.schemas import (
    DriverListResponse,
    DriverResponse,
    ErrorResponse,
    SessionListResponse,
    SessionResponse,
)

router = APIRouter(prefix="/api/v1/sessions", tags=["sessions"])


@router.get(
    "",
    response_model=SessionListResponse,
    summary="List F1 sessions",
)
def get_sessions(
    season: int | None = Query(None, ge=2018, description="Filter by F1 season year"),
    event_name: str | None = Query(None, min_length=1, description="Substring match on event name"),
    sort_by: Literal["session_key", "season", "event_name", "started_at"] = Query(
        "started_at", description="Column used for sorting"
    ),
    sort_order: Literal["asc", "desc"] = Query("desc", description="Sort direction"),
    limit: int = Query(50, ge=1, le=200, description="Maximum sessions per page"),
    offset: int = Query(0, ge=0, description="Number of sessions to skip"),
    conn: Any = Depends(get_db_connection),
) -> SessionListResponse:
    rows, total = list_sessions(
        conn,
        season=season,
        event_name=event_name,
        sort_by=sort_by,
        sort_order=sort_order,
        limit=limit,
        offset=offset,
    )
    return SessionListResponse(
        items=[SessionResponse(**row) for row in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/{session_key}",
    response_model=SessionResponse,
    summary="Get session metadata",
    responses={404: {"model": ErrorResponse}},
)
def get_session_by_key(
    session_key: int,
    conn: Any = Depends(get_db_connection),
) -> SessionResponse:
    row = get_session(conn, session_key)
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_key} not found.",
        )
    return SessionResponse(**row)


@router.get(
    "/{session_key}/drivers",
    response_model=DriverListResponse,
    summary="List drivers for a session",
    responses={404: {"model": ErrorResponse}},
)
def get_drivers_for_session(
    session_key: int,
    conn: Any = Depends(get_db_connection),
) -> DriverListResponse:
    if get_session(conn, session_key) is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_key} not found.",
        )
    rows = list_session_drivers(conn, session_key)
    return DriverListResponse(
        session_key=session_key,
        items=[DriverResponse(**row) for row in rows],
    )

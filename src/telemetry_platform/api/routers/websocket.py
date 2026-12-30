"""WebSocket endpoint and status endpoint for live processed telemetry events."""

from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Query, WebSocket, WebSocketDisconnect

from telemetry_platform.api.broadcaster import TelemetryBroadcaster
from telemetry_platform.api.dependencies import get_broadcaster
from telemetry_platform.api.schemas import WebSocketStatusResponse

router = APIRouter(prefix="/api/v1/ws", tags=["websocket"])


@router.get(
    "/status",
    response_model=WebSocketStatusResponse,
    summary="WebSocket and Kafka broadcaster status",
)
def get_ws_status(
    broadcaster: TelemetryBroadcaster = Depends(get_broadcaster),
) -> WebSocketStatusResponse:
    return WebSocketStatusResponse(**broadcaster.status_snapshot())


@router.websocket("/telemetry")
async def stream_telemetry_ws(
    websocket: WebSocket,
    session_key: int = Query(..., ge=1, description="Session key to subscribe to"),
    driver_number: int | None = Query(None, ge=1, description="Optional car number filter"),
) -> None:
    """Stream processed telemetry events filtered by session_key and optional driver_number.

    Clients may send `{"type": "ping"}` to receive `{"type": "pong"}`.
    If a client falls behind and its bounded queue fills up, it is disconnected cleanly.
    """
    broadcaster: TelemetryBroadcaster = websocket.app.state.broadcaster
    await websocket.accept()
    sub = broadcaster.register(session_key=session_key, driver_number=driver_number)

    try:
        while True:
            recv_task = asyncio.create_task(websocket.receive_text())
            queue_task = asyncio.create_task(sub.queue.get())
            done, pending = await asyncio.wait(
                {recv_task, queue_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

            if queue_task in done:
                event = queue_task.result()
                if event is None:
                    await websocket.close(code=1013, reason="Slow consumer or server shutdown")
                    break
                await websocket.send_json(event)

            if recv_task in done:
                raw_text = recv_task.result()
                try:
                    msg = json.loads(raw_text)
                except ValueError:
                    continue
                if isinstance(msg, dict) and msg.get("type") == "ping":
                    await websocket.send_json({"type": "pong"})
    except WebSocketDisconnect:
        pass
    finally:
        broadcaster.unregister(sub.client_id)

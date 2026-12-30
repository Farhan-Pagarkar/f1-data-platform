"""Pydantic response models for the F1 Telemetry API."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ErrorResponse(BaseModel):
    """Consistent error payload returned on HTTP failures."""

    detail: str = Field(..., examples=["Session 9999 not found."])


class HealthLiveResponse(BaseModel):
    status: str = Field(..., examples=["ok"])


class HealthReadyResponse(BaseModel):
    status: str = Field(..., examples=["ready"])
    database: str = Field(..., examples=["ok"])
    kafka_broadcaster: str = Field(..., examples=["running", "unavailable", "disabled"])


class SessionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    session_key: int = Field(..., examples=[9472])
    meeting_key: int | None = Field(None, examples=[1229])
    season: int | None = Field(None, examples=[2024])
    event_name: str | None = Field(None, examples=["Bahrain Grand Prix"])
    session_name: str | None = Field(None, examples=["R"])
    source: str | None = Field(None, examples=["openf1"])
    started_at: datetime | None = None
    ended_at: datetime | None = None
    driver_count: int | None = Field(None, examples=[20])
    created_at: datetime | None = None


class SessionListResponse(BaseModel):
    items: list[SessionResponse]
    total: int
    limit: int
    offset: int


class DriverResponse(BaseModel):
    session_key: int = Field(..., examples=[9472])
    driver_number: int = Field(..., examples=[1])
    full_name: str | None = Field(None, examples=["Max VERSTAPPEN"])
    name_acronym: str | None = Field(None, examples=["VER"])
    team_name: str | None = Field(None, examples=["Red Bull Racing"])
    team_colour: str | None = Field(None, examples=["3671C6"])


class DriverListResponse(BaseModel):
    session_key: int
    items: list[DriverResponse]


class TelemetryRecordResponse(BaseModel):
    event_id: str
    timestamp: datetime
    driver_number: int
    speed_kph: float | None = None
    rpm: int | None = None
    gear: int | None = None
    throttle_pct: float | None = None
    brake_pressed: bool | None = None
    drs_status: int | None = None
    quality_status: str = Field(..., examples=["ok", "warning", "error"])
    quality_flags: list[str] = Field(default_factory=list)


class TelemetryPageResponse(BaseModel):
    session_key: int
    items: list[TelemetryRecordResponse]
    next_cursor: str | None = None
    has_more: bool = False
    limit: int


class LatestTelemetryResponse(BaseModel):
    session_key: int
    items: list[TelemetryRecordResponse]


class DriverTelemetryCount(BaseModel):
    driver_number: int
    event_count: int


class TelemetrySummaryResponse(BaseModel):
    session_key: int
    total_events: int
    unique_drivers: int
    first_timestamp: datetime | None = None
    last_timestamp: datetime | None = None
    avg_speed_kph: float | None = None
    max_speed_kph: float | None = None
    events_per_driver: list[DriverTelemetryCount]
    quality_status_counts: dict[str, int]


class AnomalyRecordResponse(BaseModel):
    anomaly_id: str
    event_id: str
    session_key: int
    driver_number: int
    timestamp: datetime
    rule_id: str = Field(..., examples=["THROTTLE_OUT_OF_RANGE"])
    severity: str = Field(..., examples=["warning", "error"])
    observed_value: Any = None
    expected_range: dict[str, Any] | None = None
    description: str


class AnomalyPageResponse(BaseModel):
    session_key: int
    items: list[AnomalyRecordResponse]
    next_cursor: str | None = None
    has_more: bool = False
    limit: int


class NamedCount(BaseModel):
    key: str
    count: int


class DriverAnomalyCount(BaseModel):
    driver_number: int
    count: int


class AnomalySummaryResponse(BaseModel):
    session_key: int
    total_anomalies: int
    by_rule: list[NamedCount]
    by_severity: list[NamedCount]
    by_driver: list[DriverAnomalyCount]


class WebSocketStatusResponse(BaseModel):
    kafka_status: str = Field(..., examples=["running", "unavailable", "disabled", "stopped"])
    topic: str = Field(..., examples=["f1.telemetry.processed"])
    consumer_group: str = Field(..., examples=["f1-telemetry-api-ws"])
    connected_clients: int
    messages_broadcast: int
    slow_client_disconnects: int
    mode: str = "single-process-in-memory"

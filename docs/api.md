# Telemetry API

FastAPI backend exposing historical telemetry stored in PostgreSQL and a single-process WebSocket stream backed by Kafka (`f1.telemetry.processed`).

Interactive OpenAPI docs are served at `/docs`, and the OpenAPI schema is served at `/openapi.json`.

## Loading Metadata Before Querying

Session and driver endpoints read from PostgreSQL (`f1_sessions` and `f1_session_drivers`), not directly from Parquet files. Initialize the schema and load metadata once per session:

```bash
f1-db init
f1-db load-metadata \
  --telemetry-file data/processed/2024_bahrain-grand-prix_r_telemetry.parquet \
  --drivers-file data/processed/2024_bahrain-grand-prix_r_drivers.parquet
```

Both commands are idempotent (`CREATE TABLE IF NOT EXISTS` and `ON CONFLICT ... DO UPDATE`). Missing optional metadata fields are stored as `NULL`.

## Starting the API

```bash
f1-api serve --host 127.0.0.1 --port 8000
```

Pass `--reload` only for local development. Always run with **one Uvicorn worker** because the in-memory WebSocket broadcaster is process-local.

## REST Endpoints

- `GET /health/live`: process liveness check (`{"status": "ok"}`).
- `GET /health/ready`: checks PostgreSQL connectivity and reports Kafka broadcaster state separately. Returns `503` only when PostgreSQL is unavailable.
- `GET /api/v1/sessions`: paginated session list with optional `season`, `event_name`, `sort_by`, `sort_order`, `limit`, and `offset`.
- `GET /api/v1/sessions/{session_key}`: single session metadata (`404` if missing).
- `GET /api/v1/sessions/{session_key}/drivers`: participating drivers for the session (`404` if session missing).
- `GET /api/v1/sessions/{session_key}/telemetry`: keyset-paginated telemetry (`driver_number`, `start_time`, `end_time`, `quality_status`, `limit` up to `1000`, `cursor`). Cursors encode `(timestamp, event_id)` in URL-safe base64 so duplicate timestamps paginate deterministically.
- `GET /api/v1/sessions/{session_key}/telemetry/latest`: latest telemetry event per driver (or for one `driver_number`).
- `GET /api/v1/sessions/{session_key}/telemetry/summary`: SQL aggregates (total events, unique drivers, first/last timestamps, average/max speed, counts per driver, quality status counts).
- `GET /api/v1/sessions/{session_key}/anomalies`: keyset-paginated anomalies (`driver_number`, `rule_id`, `severity`, `start_time`, `end_time`, `limit`, `cursor`).
- `GET /api/v1/sessions/{session_key}/anomalies/summary`: anomaly counts grouped by rule, severity, and driver.
- `GET /api/v1/ws/status`: broadcaster state, consumer group, connected client count, broadcast counter, and slow-client disconnects.

## WebSocket Streaming

Endpoint: `WS /api/v1/ws/telemetry?session_key=<int>&driver_number=<optional int>`

- Consumes from `f1.telemetry.processed` using its own consumer group (`KAFKA_API_GROUP_ID`, default `f1-telemetry-api-ws`) so it never interferes with `f1-sink`.
- Kafka polling runs in a background daemon thread and dispatches matching events to client queues via the asyncio event loop.
- Clients receive the existing processed event JSON schema (including `quality_status` and `quality_flags`).
- Send `{"type": "ping"}` to receive `{"type": "pong"}`.
- Each client uses a bounded queue (`API_WS_QUEUE_SIZE`, default `200`). If a client falls behind and its queue fills, it is disconnected cleanly (`1013`) without blocking other clients.
- If Kafka is unreachable at startup, the broadcaster marks itself `unavailable` and REST endpoints stay healthy.

## Error Handling and Limits

- Invalid timestamps (missing timezone or `start_time > end_time`) and malformed cursors return `400`.
- Missing sessions return `404`.
- Out-of-range query parameters return `422`.
- Database errors return `503` without exposing SQL queries, credentials, or stack traces.
- The broadcaster does not scale horizontally across multiple workers or replicas, and WebSocket delivery is best-effort; clients recover missed history via the REST endpoints.
- Authentication is not implemented yet. CORS allows only explicit origins from `API_CORS_ORIGINS` (wildcards are rejected).

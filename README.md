# F1 Telemetry Intelligence Platform

A Formula 1 data engineering project built incrementally. It pulls historical car telemetry, normalizes and checks data quality without altering raw values, replays historical sessions through Kafka, evaluates rule-based anomalies, persists processed data in PostgreSQL, and serves REST queries and WebSocket streams via FastAPI.

It replays historical race data rather than connecting to live F1 team telemetry feeds.

## Architecture

```text
OpenF1 / FastF1 -> f1-ingest -> data/raw/ and data/processed/ (Parquet)
                                      |                   |
                         f1-stream replay      f1-db load-metadata
                                      |                   |
                                      v                   v
                    Kafka: f1.telemetry.raw     PostgreSQL: f1_sessions,
                                      |                     f1_session_drivers
                           f1-process consume
                     +----------------+----------------+
                     |                |                |
                     v                v                v
          f1.telemetry.processed  f1.telemetry.anomalies  f1.telemetry.dead-letter
               |          |           |                |
               |          +-----------+----------------+
               |                      |
               |                f1-sink consume (+ f1.telemetry.sink-dead-letter on bad payloads)
               |                      |
               v                      v
      f1-api (WebSocket)     PostgreSQL (events, anomalies, dead letters)
               ^                      |
               +----------------------+ (REST queries via FastAPI)
```

## Implemented

- **Ingestion (`f1-ingest`)**: OpenF1 (`--source openf1`, default, 30-minute UTC chunks, JSON cache, `Retry-After`/backoff on HTTP 429, empty-window 404 handling) and FastF1 (`--source fastf1`, requires F1 TV account). Supports `--driver` and OpenF1 `--all-drivers`.
- **Canonical schema & quality (`processing/`)**: 11-column UTC schema (`schema_version = "1.0.0"`), separate driver metadata Parquet, and non-destructive profiling/quality reports ([docs/data_dictionary.md](docs/data_dictionary.md)).
- **Kafka replay & processing (`f1-kafka`, `f1-stream`, `f1-process`)**: Single-node Apache Kafka `4.4.0` KRaft broker with 5 explicit topics (`f1.telemetry.raw`, `f1.telemetry.processed`, `f1.telemetry.anomalies`, `f1.telemetry.dead-letter`, `f1.telemetry.sink-dead-letter`), 4 partitions, replication factor 1, 7-day retention. See [docs/kafka_event_contract.md](docs/kafka_event_contract.md) and [docs/anomaly_rules.md](docs/anomaly_rules.md).
- **PostgreSQL storage & hardened sink (`f1-db`, `f1-sink`)**: `postgres:16.16-alpine3.24` with plain parameterized SQL via `psycopg 3`, tables for `telemetry_events`, `telemetry_anomalies`, `telemetry_dead_letters`, `f1_sessions`, and `f1_session_drivers`. Sink routes permanent failures to `f1.telemetry.sink-dead-letter` and retries transient DB errors with bounded backoff.
- **FastAPI backend (`f1-api`)**: REST endpoints for health, sessions, drivers, keyset-paginated telemetry, latest snapshots, SQL summaries, anomalies, and a single-process Kafka WebSocket broadcaster (`WS /api/v1/ws/telemetry`). See [docs/api.md](docs/api.md).
- **Verified Bahrain 2024 reports** (`session_key = 9472`): [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md) and [docs/quality_report_2024_bahrain_r.md](docs/quality_report_2024_bahrain_r.md).

## Setup

Targets Python 3.11 (tested on Ubuntu 26.04.1 LTS with Python 3.11.16).

Linux / macOS:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

Windows (PowerShell):

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

Copy `.env.example` to `.env` before running Docker services if you want to override defaults (`.env` is gitignored).

## Usage

### 1. Ingest data (if not already present locally)

```bash
f1-ingest --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --all-drivers --report-path docs/quality_report_2024_bahrain_r.md
```

### 2. Start services, initialize topics, schema, and metadata

Requires Docker and Docker Compose:

```bash
docker compose up -d
f1-kafka topics
f1-db init
f1-db load-metadata \
  --telemetry-file data/processed/2024_bahrain-grand-prix_r_telemetry.parquet \
  --drivers-file data/processed/2024_bahrain-grand-prix_r_drivers.parquet
```

### 3. Run processor, sink, replay, and API

```bash
# Terminal 1: stream processor
f1-process consume --group-id f1-telemetry-processor

# Terminal 2: PostgreSQL sink
f1-sink consume --group-id f1-telemetry-storage

# Terminal 3: FastAPI server (single worker for in-memory WebSocket broadcaster)
f1-api serve --host 127.0.0.1 --port 8000

# Terminal 4: replay 5,000 events at 100x speed
f1-stream replay \
  --input data/processed/2024_bahrain-grand-prix_r_telemetry.parquet \
  --speed 100 \
  --limit 5000
```

OpenAPI docs are available at `http://127.0.0.1:8000/docs` and `/openapi.json`.

Stop services with `docker compose down` (`-v` also deletes persisted volumes).

## Running Tests

Regular tests run offline without Docker, Kafka, or PostgreSQL:

```bash
pytest
```

Optional integration tests (`tests/test_kafka_integration.py`, `tests/test_postgres_kafka_integration.py`, `tests/test_api_integration.py`) skip automatically when required services are unreachable.

## Known Limitations

- Replays historical telemetry rather than live F1 feeds.
- Live Docker/Kafka/PostgreSQL integration tests were skipped on hosts without Docker installed.
- The WebSocket broadcaster is single-process and in-memory; run one worker only and use REST endpoints to recover missed events after disconnects.
- No frontend UI, authentication, or ML-based anomaly detection is implemented yet.
- OpenF1 `car_data` has no `Distance` field, and `/location` (`x`, `y`, `z`) is not yet ingested.
- `--all-drivers` supports OpenF1 only; FastF1 requires an F1 TV account.

## Planned Work

Not yet implemented:
- Interactive dashboard frontend.
- Location coordinate ingestion and distance estimation.
- API authentication.
- Prometheus/Grafana metrics and monitoring.
- Stateful and ML-based anomaly detection.

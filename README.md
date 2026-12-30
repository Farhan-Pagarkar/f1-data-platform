# F1 Telemetry Intelligence Platform

A Formula 1 data engineering project built incrementally. It pulls historical car telemetry, normalizes and checks data quality without altering raw values, replays historical sessions through Kafka, evaluates rule-based anomalies, routes invalid payloads to a dead-letter topic, and persists processed data in PostgreSQL.

It replays historical race data rather than connecting to live F1 team telemetry feeds.

## Architecture

```text
OpenF1 / FastF1 -> f1-ingest -> data/raw/ and data/processed/ (Parquet)
                                      |
                                      v
                                f1-stream replay
                                      |
                                      v
                           Kafka: f1.telemetry.raw (4 partitions)
                                      |
                                      v
                                f1-process consume
                     +----------------+----------------+
                     |                |                |
                     v                v                v
          f1.telemetry.processed  f1.telemetry.anomalies  f1.telemetry.dead-letter
                     |                |                |
                     +----------------+----------------+
                                      |
                                      v
                                f1-sink consume
                                      |
                                      v
            PostgreSQL (telemetry_events, telemetry_anomalies, telemetry_dead_letters)
```

## Implemented

- **Ingestion (`f1-ingest`)**:
  - OpenF1 (`--source openf1`, default): historical `car_data` in 30-minute UTC windows with local JSON caching, `Retry-After` / exponential backoff on HTTP 429, empty-window 404 handling, and no login required.
  - FastF1 (`--source fastf1`): uses `fastf1.Cache` and `pick_drivers()`; requires an authenticated F1 TV account in FastF1 3.10.0.
  - Single-driver raw extracts (`--driver VER`) and full-session OpenF1 ingestion (`--all-drivers`).
- **Canonical schema & quality (`processing/`)**: 11-column UTC schema (`schema_version = "1.0.0"`), separate driver metadata Parquet, and non-destructive profiling/quality reports. See [docs/data_dictionary.md](docs/data_dictionary.md).
- **Kafka replay (`docker-compose.yml`, `f1-kafka`, `f1-stream`)**:
  - Single-node Apache Kafka `4.4.0` KRaft broker (no ZooKeeper) with persistent volume and dual listeners (`kafka:29092` internal, `localhost:9092` host).
  - Five topics initialized explicitly via `f1-kafka topics` (auto-creation disabled): `f1.telemetry.raw`, `f1.telemetry.processed`, `f1.telemetry.anomalies`, `f1.telemetry.dead-letter`, and `f1.telemetry.sink-dead-letter` (4 partitions, replication factor 1, 7-day default retention).
  - Deterministic JSON event contract ([docs/kafka_event_contract.md](docs/kafka_event_contract.md)) keyed by `<session_key>:<driver_number>`.
- **Stream processing & anomaly detection (`f1-process consume`)**:
  - Separates structural failures (routed to `f1.telemetry.dead-letter` with original coordinates and raw payload) from signal quality anomalies (`NEGATIVE_SPEED`, `NEGATIVE_RPM`, `GEAR_OUT_OF_RANGE`, `THROTTLE_OUT_OF_RANGE`). See [docs/anomaly_rules.md](docs/anomaly_rules.md).
  - Preserves all source telemetry fields untouched (including `meeting_key`), adding `quality_status`, `quality_flags`, and UTC `processed_at`.
  - Uses bounded batches and commits source offsets only after every output message in the batch confirms delivery.
- **PostgreSQL storage & sink (`f1-db init`, `f1-sink consume`)**:
  - `postgres:16.16-alpine3.24` in Docker Compose with persistent volume `postgres-data`, `pg_isready` health check, and environment-based credentials.
  - Plain parameterized SQL via `psycopg 3` (no ORM) creating `telemetry_events`, `telemetry_anomalies`, and `telemetry_dead_letters` with `CREATE TABLE IF NOT EXISTS` and indexes on session, driver, timestamp, anomaly rule, and severity.
  - Sink consumes `processed`, `anomalies`, and `dead-letter`. Valid messages commit PostgreSQL transactions (`ON CONFLICT (...) DO NOTHING`) before committing Kafka offsets.
  - Permanently invalid sink messages (malformed JSON, missing fields, invalid timestamps, bad field types, or malformed records arriving on `f1.telemetry.dead-letter`) are routed to `f1.telemetry.sink-dead-letter` with `dead_letter_id = SHA-256(<topic>:<partition>:<offset>)`. Source offsets commit only after DLQ delivery confirms; this avoids both poison-message stalls and DLQ loops.
  - Transient database errors roll back, retry with bounded exponential backoff (`--max-retries`, `--retry-backoff`), never route to the DLQ, and leave affected partitions blocked from advancing offsets past the failed record.
- **Verified Bahrain 2024 reports** (`session_key = 9472`): [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md) and [docs/quality_report_2024_bahrain_r.md](docs/quality_report_2024_bahrain_r.md).

## Delivery Guarantees

- **Processing (`f1-process`)**: At-least-once. Source offsets commit only after processed, anomaly, and dead-letter deliveries confirm for a batch. If an output delivery fails, affected source offsets stay uncommitted.
- **Storage (`f1-sink`)**: At-least-once into Kafka, idempotent into PostgreSQL. A DB transaction may commit before the Kafka offset commit succeeds, causing a redelivery on crash/restart. Deterministic primary keys (`event_id`, `anomaly_id`, `dead_letter_id`) combined with `ON CONFLICT DO NOTHING` keep repeated writes safe.
- **Replay producer (`f1-stream replay`)**: Producer idempotence prevents retry duplicates within a single producer session, not across repeated full replays.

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

Copy `.env.example` to `.env` before starting Docker services if you want to override defaults (`.env` is gitignored).

## Usage

### 1. Ingest data (if not already present locally)

```bash
f1-ingest --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --all-drivers --report-path docs/quality_report_2024_bahrain_r.md
```

### 2. Start Kafka and PostgreSQL

Requires Docker and Docker Compose:

```bash
docker compose up -d
f1-kafka topics
f1-db init
```

### 3. Run the streaming pipeline

In separate terminals:

```bash
# Terminal 1: stream processor
f1-process consume --group-id f1-telemetry-processor

# Terminal 2: PostgreSQL sink
f1-sink consume --group-id f1-telemetry-storage

# Terminal 3: replay 5,000 events at 100x speed
f1-stream replay \
  --input data/processed/2024_bahrain-grand-prix_r_telemetry.parquet \
  --speed 100 \
  --limit 5000
```

Stop services cleanly:

```bash
docker compose down
```

Use `docker compose down -v` only if you want to delete the persisted `kafka-data` and `postgres-data` volumes.

## Running Tests

Regular tests run offline without Docker, Kafka, or PostgreSQL:

```bash
pytest
```

Optional live integration tests (`tests/test_kafka_integration.py` and `tests/test_postgres_kafka_integration.py`) skip automatically when brokers or PostgreSQL are unreachable and run once `docker compose up -d` is up.

## Known Limitations

- Replays historical telemetry rather than live F1 feeds.
- `f1.telemetry.dead-letter` holds invalid raw messages from `f1-process`; `f1.telemetry.sink-dead-letter` holds permanently invalid messages that `f1-sink` cannot persist.
- Live Docker/Kafka/PostgreSQL integration tests were skipped on hosts without Docker installed.
- Anomaly rules are stateless single-event range checks; spike, drift, and ML anomaly detection are not implemented.
- OpenF1 `car_data` has no `Distance` field, and `/location` (`x`, `y`, `z`) is not yet ingested.
- `--all-drivers` supports OpenF1 only; FastF1 requires an F1 TV account.

## Planned Work

Not yet implemented:
- Location coordinate ingestion and distance estimation.
- FastAPI service and dashboard UI.
- Prometheus/Grafana metrics and monitoring.
- ML-based anomaly detection and multi-event stateful checks.

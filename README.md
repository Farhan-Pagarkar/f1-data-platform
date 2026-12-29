# F1 Telemetry Intelligence Platform

A Formula 1 data engineering project built incrementally. It pulls historical car telemetry, checks schema and data quality without dropping raw values, stores raw and normalized datasets in Parquet, and includes a Kafka replay producer and consumer to simulate timestamped telemetry streams locally.

It replays historical race data rather than connecting to live F1 team telemetry feeds.

## Implemented

- Python `src/` package (`telemetry_platform`) targeting Python 3.11.
- Ingestion (`f1-ingest`):
  - OpenF1 (`--source openf1`, default): historical `car_data` in 30-minute UTC windows with local JSON caching, `Retry-After` / exponential backoff on HTTP 429, empty-window 404 handling, and no login required.
  - FastF1 (`--source fastf1`): uses `fastf1.Cache` and `pick_drivers()`; requires an authenticated F1 TV account in FastF1 3.10.0.
  - Single-driver raw extracts (`--driver VER`) under `data/raw/` and full-session OpenF1 ingestion (`--all-drivers`) under `data/processed/`.
- Canonical normalization (`processing/normalization.py`) mapping OpenF1 and FastF1 telemetry into one 11-column UTC schema (`schema_version = "1.0.0"`). See [docs/data_dictionary.md](docs/data_dictionary.md).
- Non-destructive profiling (`processing/profiling.py`) and canonical quality checks (`processing/quality.py`) separating errors from warnings.
- Parquet storage (`storage/parquet_store.py`) with Snappy compression and embedded JSON schema metadata.
- Kafka streaming replay (`docker-compose.yml`, `f1-kafka`, `f1-stream`):
  - Single-node Apache Kafka `4.4.0` KRaft broker (no ZooKeeper) with persistent volume and dual listeners (`kafka:29092` internal, `localhost:9092` host).
  - Topic initialization (`f1-kafka topics`) creating `f1.telemetry.raw` with 4 partitions, replication factor 1, and configurable retention (default 7 days).
  - Deterministic JSON event serialization (`streaming/events.py`) using `event_id` = SHA-256 of `<session_key>:<driver_number>:<timestamp_iso>`, message key `<session_key>:<driver_number>`, and source timestamp as Kafka record timestamp. See [docs/kafka_event_contract.md](docs/kafka_event_contract.md).
  - Replay producer (`f1-stream replay`) sorting stably by `(timestamp, driver_number)`, pacing with a monotonic clock at configurable speeds (`1x`, `5x`, `10x`, `50x`, `100x`, etc.), and supporting `--limit`, `--start-time`, and `--end-time`.
  - Consumer (`f1-stream consume`) with `enable.auto.commit=False`, JSON and schema validation, explicit offset commits only on valid events, periodic throughput stats, and graceful shutdown.
- Verified sample reports for the 2024 Bahrain Grand Prix Race (`session_key = 9472`):
  - [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md) (`VER`, 22,197 rows)
  - [docs/quality_report_2024_bahrain_r.md](docs/quality_report_2024_bahrain_r.md) (20 drivers, 443,940 rows)
- 61 offline unit tests plus 1 optional Kafka integration test (`tests/test_kafka_integration.py`, skipped when no broker is reachable).

## Streaming Architecture

```text
data/processed/2024_bahrain-grand-prix_r_telemetry.parquet
        |
        v
  f1-stream replay (sort by timestamp, driver_number; monotonic pacing)
        |  key: <session_key>:<driver_number>, JSON event, source epoch ms
        v
  Kafka (apache/kafka:4.4.0, KRaft, topic: f1.telemetry.raw, 4 partitions)
        |
        v
  f1-stream consume (validate JSON/schema, commit valid offsets, report stats)
```

## Storage Choice

Raw and processed extracts are stored in separate directories (`data/raw/` and `data/processed/`) using Parquet with Snappy compression. The 20-driver 2024 Bahrain Race dataset (443,940 rows, 11 columns) compresses to ~2.5 MB, and driver metadata is kept in a separate 20-row file (~6.1 KB) to avoid duplicating string columns across telemetry rows. Embedding metadata inside the Parquet schema avoids sidecar JSON files drifting out of sync. The trade-off is that Parquet files are binary and require `pyarrow` or another Parquet reader to inspect.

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

## Usage

### 1. Ingest data (if not already present locally)

```bash
f1-ingest --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --all-drivers --report-path docs/quality_report_2024_bahrain_r.md
f1-ingest --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER --report-path docs/profiling_report_2024_bahrain_r.md
```

`--driver` and `--all-drivers` are mutually exclusive. FastF1 single-driver ingestion requires F1 TV authentication (`python -m fastf1 auth f1tv --authenticate --method password`).

### 2. Start Kafka and create the topic

Requires Docker and Docker Compose:

```bash
docker compose up -d
f1-kafka topics
```

Defaults create `f1.telemetry.raw` with `partitions=4`, `replication_factor=1`, and `retention_ms=604800000` (7 days).

### 3. Replay and consume telemetry

In one terminal, start the consumer:

```bash
f1-stream consume --topic f1.telemetry.raw --group-id f1-telemetry-monitor
```

In another terminal, replay events at configurable speeds:

```bash
# 5,000 events at 100x speed (~0.65s of replay for ~65s of race telemetry)
f1-stream replay \
  --input data/processed/2024_bahrain-grand-prix_r_telemetry.parquet \
  --speed 100 \
  --limit 5000

# Filtered time window at 10x speed
f1-stream replay \
  --speed 10 \
  --start-time 2024-03-02T15:03:00Z \
  --end-time 2024-03-02T15:04:00Z

# Full 99-minute race at 50x speed (~2 minutes wall time)
f1-stream replay --speed 50
```

Stop Kafka cleanly when finished:

```bash
docker compose down
```

Use `docker compose down -v` only if you want to remove the persisted `kafka-data` volume.

Copy `.env.example` to `.env` to override ingestion or Kafka defaults (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TELEMETRY_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_AUTO_OFFSET_RESET`, `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_RETENTION_MS`).

## Running Tests

Regular tests run offline without Docker or internet access:

```bash
pytest
```

The integration test in `tests/test_kafka_integration.py` skips automatically when no Kafka broker is reachable on `KAFKA_BOOTSTRAP_SERVERS` and runs when a broker is up.

## Known Limitations

- Replays historical telemetry rather than real-time F1 feeds.
- Producer idempotence prevents duplicate writes from client retries within one producer session, not duplicates from running `f1-stream replay` multiple times. Use `event_id` downstream for deduplication.
- Consumers do not commit rejected messages and do not yet route malformed events to a dead-letter topic.
- `--all-drivers` currently supports OpenF1 only. FastF1 3.10.0 requires an F1 TV account for live-timing endpoints.
- OpenF1 `car_data` has no `Distance` field, and `/location` (`x`, `y`, `z`) is not yet ingested.
- Upstream sensor artifacts are preserved and flagged as warnings rather than altered or dropped (in the 2024 Bahrain GP Race: 1,406 `throttle_pct` readings of `104.0` and 54 `gear` readings above `8` for driver `#2`).

## Planned Work

Not yet implemented:
- Dead-letter topic routing for rejected stream events.
- Location coordinate ingestion and distance estimation.
- PostgreSQL storage modelling.
- Anomaly detection, FastAPI service, dashboard, and Prometheus/Grafana monitoring.

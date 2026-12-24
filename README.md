# F1 Telemetry Intelligence Platform

A portfolio-grade Formula 1 data engineering platform built incrementally. It ingests historical F1 telemetry, validates and profiles vehicle signals, stores raw datasets in Parquet, and lays the foundation for streaming, APIs, dashboards, and observability in future milestones.

## Current Milestone: Milestone 1 — Project Initialisation & Data Acquisition

Implemented in this milestone:
- Clean Python `src/` package layout (`telemetry_platform`)
- Dual ingestion adapters:
  - **OpenF1 (`--source openf1`, default)** — works out-of-the-box with no authentication for historical telemetry, chunked in 15-minute UTC windows with local JSON caching and retry/backoff handling
  - **FastF1 (`--source fastf1`)** — ready to use when authenticated with an F1 TV account (`python -m fastf1 auth f1tv --authenticate`)
- Non-destructive telemetry validation and profiling (schema, missing values, duplicates, timestamp range, monotonicity, estimated sampling frequency) supporting both OpenF1 snake_case and FastF1 column names
- Raw Parquet persistence with embedded schema metadata (`season`, `event`, `session`, `driver`, `source`, `row_count`, `column_count`, `extracted_at_utc`)
- Profiling report for the 2024 Bahrain Grand Prix Race (`VER`, 22,197 rows) in [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md)
- 27 offline unit tests (no internet required)

Not yet implemented (planned for future milestones):
- Apache Kafka streaming simulator, PostgreSQL warehouse, FastAPI service, Streamlit/Plotly dashboard, Prometheus/Grafana monitoring, Docker Compose orchestration, and anomaly detection.

## Project Structure

```text
f1-data-platform/
├── data/
│   ├── processed/          # Future cleaned/feature-engineered outputs (gitignored)
│   └── raw/                # Raw Parquet telemetry extracts (gitignored)
├── docs/
│   └── profiling_report_2024_bahrain_r.md
├── src/
│   └── telemetry_platform/
│       ├── __init__.py
│       ├── cli.py          # Command-line entrypoint (`f1-ingest`)
│       ├── config.py       # SessionConfig & .env loading
│       ├── ingestion/
│       │   ├── __init__.py
│       │   ├── fastf1_client.py
│       │   └── openf1_client.py
│       ├── processing/
│       │   ├── __init__.py
│       │   └── profiling.py
│       └── storage/
│           ├── __init__.py
│           └── parquet_store.py
├── tests/
│   ├── test_config.py
│   ├── test_ingestion_unit.py
│   ├── test_parquet_store.py
│   └── test_profiling.py
├── .env.example
├── .gitignore
├── pyproject.toml
└── README.md
```

## Setup (Python 3.11)

This project targets **Python 3.11** (tested on Ubuntu 26.04.1 LTS with Python 3.11.16) and runs portably on Linux and Windows.

### Linux / macOS

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

### Windows (PowerShell)

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

## Usage

### Default ingestion via OpenF1 (no login required)

```bash
f1-ingest \
  --source openf1 \
  --season 2024 \
  --event "Bahrain Grand Prix" \
  --session R \
  --driver VER \
  --report-path docs/profiling_report_2024_bahrain_r.md
```

Or invoke as a module:

```bash
python -m telemetry_platform.cli --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER
```

### Optional ingestion via FastF1 (requires F1 TV account)

FastF1 3.10.0 requires an active F1 TV account for F1 live-timing API endpoints:

```bash
python -m fastf1 auth f1tv --authenticate --method password
f1-ingest --source fastf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER
```

### Configuration

Copy `.env.example` to `.env` to override defaults (`F1_SOURCE`, `F1_SEASON`, `F1_EVENT`, `F1_SESSION`, `F1_DRIVER`, `F1_CACHE_DIR`, `F1_RAW_DIR`). CLI flags take precedence over environment variables.

The first run caches API responses under `.fastf1_cache/` (gitignored). Raw Parquet outputs are written to `data/raw/<season>_<event>_<session>_<driver>.parquet` with session metadata stored directly inside the Parquet schema metadata.

## Running Tests

Unit tests use synthetic DataFrames and mocked HTTP/FastF1 objects so they run quickly without internet access:

```bash
pytest
```

## Known Limitations (Milestone 1)

- **FastF1 auth**: FastF1 3.10.0 requires an authenticated F1 TV account; OpenF1 is used as the default unauthenticated source for historical telemetry.
- **No `Distance` in OpenF1 `car_data`**: Distance along track is not provided by OpenF1 `car_data` (flagged in the profiling report without fabricating values; it can be derived in Milestone 2 by integrating speed or joining location/lap data).
- **Single-driver raw extract**: Milestone 1 ingests one configured driver at a time into `data/raw/`.

## Roadmap

- **Milestone 2**: Canonical processed Parquet schema (normalizing OpenF1/FastF1 schemas, typing `date` as UTC `timestamp`, deriving cumulative distance), multi-driver/full-session ingestion, and automated data quality gates.
- **Milestone 3**: PostgreSQL modelling and warehouse loading.
- **Milestone 4**: Kafka real-time telemetry replay producer/consumer.
- **Milestone 5**: Anomaly detection, FastAPI service, dashboard, observability, and Docker Compose.

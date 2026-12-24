# F1 Telemetry Intelligence Platform

A Formula 1 data engineering project built incrementally. It pulls historical car telemetry, checks schema and sampling quality without modifying raw values, and writes raw data to Parquet for downstream processing.

It exists to practice real telemetry ingestion and data engineering workflows using reproducible local tooling on modest hardware (no GPU required).

## Implemented

- Python `src/` package (`telemetry_platform`) targeting Python 3.11.
- Two ingestion clients behind the `f1-ingest` CLI:
  - OpenF1 (`--source openf1`, default): fetches historical `car_data` in 15-minute UTC windows with local JSON caching, retry/backoff, and no login required.
  - FastF1 (`--source fastf1`): uses `fastf1.Cache` and `pick_drivers()`; requires an authenticated F1 TV account in FastF1 3.10.0.
- Non-destructive validation and profiling in `profiling.py` (column availability, dtypes, missing counts, exact duplicate rows, timestamp monotonicity, and estimated sampling rate). Supports both OpenF1 snake_case names and FastF1 column names without renaming raw columns.
- Raw Parquet storage in `parquet_store.py` using Snappy compression with session metadata embedded in the Parquet schema metadata (`season`, `event`, `session`, `driver`, `source`, `row_count`, `column_count`, `extracted_at_utc`).
- Verified sample profiling report for the 2024 Bahrain Grand Prix Race (`VER`, 22,197 rows): [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md).
- 27 offline unit tests using synthetic DataFrames and mocked HTTP/FastF1 objects.

## Storage Choice

Raw extracts use Parquet (Snappy) instead of CSV or raw JSON because telemetry is numeric and columnar, Parquet compresses a full race extract for one driver (22,197 rows) to ~274 KB, and embedding session metadata inside the file schema avoids separate sidecar JSON files drifting out of sync. The trade-off is that Parquet files are binary and require `pyarrow` or a compatible reader to inspect.

## Project Structure

```text
f1-data-platform/
├── AGENTS.md               # Writing, comment, doc, and commit conventions
├── data/
│   ├── processed/          # Reserved for future normalized outputs (gitignored)
│   └── raw/                # Raw Parquet telemetry extracts (gitignored)
├── docs/
│   └── profiling_report_2024_bahrain_r.md
├── src/
│   └── telemetry_platform/
│       ├── __init__.py
│       ├── cli.py          # `f1-ingest` entrypoint
│       ├── config.py       # SessionConfig and .env loading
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

Fetch historical telemetry from OpenF1 (default, no login required) and reproduce the Bahrain 2024 profiling report:

```bash
f1-ingest \
  --source openf1 \
  --season 2024 \
  --event "Bahrain Grand Prix" \
  --session R \
  --driver VER \
  --report-path docs/profiling_report_2024_bahrain_r.md
```

Or run as a module:

```bash
python -m telemetry_platform.cli --source openf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER
```

To use FastF1 instead (requires an active F1 TV account):

```bash
python -m fastf1 auth f1tv --authenticate --method password
f1-ingest --source fastf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER
```

Copy `.env.example` to `.env` to override default values (`F1_SOURCE`, `F1_SEASON`, `F1_EVENT`, `F1_SESSION`, `F1_DRIVER`, `F1_CACHE_DIR`, `F1_RAW_DIR`). CLI flags override environment variables.

API responses are cached locally under `.fastf1_cache/` (gitignored). Raw Parquet files are written to `data/raw/<season>_<event>_<session>_<driver>.parquet`.

## Running Tests

Tests run offline without downloading race data:

```bash
pytest
```

## Known Limitations

- FastF1 3.10.0 requires an authenticated F1 TV account for F1 live-timing API endpoints. OpenF1 is the default source so historical ingestion works without credentials.
- OpenF1 `car_data` does not include `Distance`. The profiling report flags it as missing without fabricating values.
- OpenF1 encodes `brake` as integer `0`/`100` and `date` as ISO-8601 strings; FastF1 uses boolean `Brake` and datetime/timedelta columns. Raw values are preserved as returned.
- Ingestion currently extracts one driver per command invocation.

## Planned Work

Not yet implemented:
- Canonical processed Parquet schema in `data/processed/` (normalized column names, typed UTC timestamps, unified brake representation, derived distance).
- Multi-driver and full-session ingestion with automated data quality checks.
- PostgreSQL storage modelling.
- Kafka replay producer/consumer for simulated live telemetry.
- Anomaly detection, FastAPI service, dashboard, Prometheus/Grafana monitoring, and Docker Compose setup.

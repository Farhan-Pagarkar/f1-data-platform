# F1 Telemetry Intelligence Platform

A Formula 1 data engineering project built incrementally. It pulls historical car telemetry, checks schema and data quality without dropping raw values, and stores raw and normalized datasets in Parquet.

It exists to practice real telemetry ingestion and data engineering workflows using reproducible local tooling on modest hardware (no GPU required).

## Implemented

- Python `src/` package (`telemetry_platform`) targeting Python 3.11.
- Two ingestion clients behind the `f1-ingest` CLI:
  - OpenF1 (`--source openf1`, default): fetches historical `car_data` in 30-minute UTC windows with local JSON caching, `Retry-After` / exponential backoff on HTTP 429, empty-window 404 handling, and no login required.
  - FastF1 (`--source fastf1`): uses `fastf1.Cache` and `pick_drivers()`; requires an authenticated F1 TV account in FastF1 3.10.0.
- Single-driver and multi-driver OpenF1 ingestion:
  - `--driver VER` keeps the raw extract under `data/raw/` and generates a profiling report.
  - `--all-drivers` fetches every participating driver sequentially, normalizes telemetry into a canonical schema, stores driver metadata separately, and writes quality reports to `data/processed/`.
  - Per-driver failures and empty responses are recorded explicitly and cause a non-zero exit code instead of reporting a complete session.
- Canonical normalization (`processing/normalization.py`) mapping both OpenF1 and FastF1 telemetry into one 11-column UTC schema (`schema_version = "1.0.0"`) without mutating input DataFrames. See [docs/data_dictionary.md](docs/data_dictionary.md).
- Non-destructive profiling (`processing/profiling.py`) and canonical quality checks (`processing/quality.py`) separating errors from warnings.
- Parquet storage (`storage/parquet_store.py`) with Snappy compression and embedded JSON schema metadata.
- Verified sample outputs for the 2024 Bahrain Grand Prix Race (`session_key = 9472`):
  - Single-driver raw profiling report (`VER`, 22,197 rows): [docs/profiling_report_2024_bahrain_r.md](docs/profiling_report_2024_bahrain_r.md).
  - Full-session multi-driver quality report (20 drivers, 443,940 rows): [docs/quality_report_2024_bahrain_r.md](docs/quality_report_2024_bahrain_r.md).
- 42 offline unit tests using synthetic DataFrames and mocked HTTP/FastF1 objects.

## Storage Choice

Raw and processed extracts are stored in separate directories (`data/raw/` and `data/processed/`) using Parquet with Snappy compression. Telemetry is numeric and columnar: the 20-driver 2024 Bahrain Race dataset (443,940 rows, 11 columns) compresses to ~2.5 MB, and driver metadata is kept in a separate 20-row file (~6.1 KB) to avoid repeating string columns on every telemetry row. Embedding metadata inside the Parquet schema avoids sidecar JSON files drifting out of sync. The trade-off is that Parquet files are binary and require `pyarrow` or another Parquet reader to inspect.

## Canonical Schema

Processed telemetry (`data/processed/<season>_<event>_<session>_telemetry.parquet`) uses:

| Column | Dtype | Notes |
| --- | --- | --- |
| `timestamp` | `datetime64[ns, UTC]` | Timezone-aware UTC timestamp |
| `session_key` | `Int64` | Session identifier |
| `meeting_key` | `Int64` | Meeting identifier |
| `driver_number` | `Int64` | Car number |
| `speed_kph` | `Float64` | Speed in km/h |
| `rpm` | `Int64` | Engine RPM |
| `gear` | `Int64` | Selected gear |
| `throttle_pct` | `Float64` | Throttle percentage |
| `brake_pressed` | `boolean` | OpenF1 `0`/`>0` and FastF1 booleans normalized to nullable boolean |
| `drs_status` | `Int64` | Original DRS status code preserved |
| `source` | `string` | `openf1` or `fastf1` |

Full field descriptions and driver metadata schema are documented in [docs/data_dictionary.md](docs/data_dictionary.md).

## Project Structure

```text
f1-data-platform/
├── data/
│   ├── processed/          # Canonical Parquet outputs and quality reports (gitignored)
│   └── raw/                # Raw single-driver Parquet extracts (gitignored)
├── docs/
│   ├── data_dictionary.md
│   ├── profiling_report_2024_bahrain_r.md
│   └── quality_report_2024_bahrain_r.md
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
│       │   ├── normalization.py
│       │   ├── profiling.py
│       │   └── quality.py
│       └── storage/
│           ├── __init__.py
│           └── parquet_store.py
├── tests/
│   ├── test_cli.py
│   ├── test_config.py
│   ├── test_ingestion_unit.py
│   ├── test_normalization.py
│   ├── test_parquet_store.py
│   ├── test_profiling.py
│   └── test_quality.py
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

### Multi-driver ingestion and normalization (OpenF1)

Fetch all participating drivers, normalize into the canonical schema, save driver metadata separately, and write quality reports (JSON + Markdown) under `data/processed/`:

```bash
f1-ingest \
  --source openf1 \
  --season 2024 \
  --event "Bahrain Grand Prix" \
  --session R \
  --all-drivers \
  --report-path docs/quality_report_2024_bahrain_r.md
```

### Single-driver raw ingestion (OpenF1)

```bash
f1-ingest \
  --source openf1 \
  --season 2024 \
  --event "Bahrain Grand Prix" \
  --session R \
  --driver VER \
  --report-path docs/profiling_report_2024_bahrain_r.md
```

`--driver` and `--all-drivers` are mutually exclusive.

### FastF1 (requires F1 TV account)

FastF1 3.10.0 requires an active F1 TV account for F1 live-timing API endpoints:

```bash
python -m fastf1 auth f1tv --authenticate --method password
f1-ingest --source fastf1 --season 2024 --event "Bahrain Grand Prix" --session R --driver VER
```

Copy `.env.example` to `.env` to override default values (`F1_SOURCE`, `F1_SEASON`, `F1_EVENT`, `F1_SESSION`, `F1_DRIVER`, `F1_CACHE_DIR`, `F1_RAW_DIR`, `F1_PROCESSED_DIR`). CLI flags override environment variables.

API responses are cached locally under `.fastf1_cache/` (gitignored).

## Running Tests

Tests run offline without downloading race data:

```bash
pytest
```

## Known Limitations

- `--all-drivers` currently supports OpenF1 only. FastF1 multi-driver extraction is not implemented.
- FastF1 3.10.0 requires an authenticated F1 TV account for live-timing endpoints.
- OpenF1 `car_data` does not include `Distance`. Track distance is not fabricated; OpenF1 `/location` coordinates (`x`, `y`, `z`) remain out of scope for now.
- Real OpenF1 feeds contain sensor artifacts that are flagged as warnings instead of being deleted (for example, in the 2024 Bahrain GP Race: 1,406 `throttle_pct` readings of `104.0` and 54 `gear` readings above `8`).

## Planned Work

Not yet implemented:
- Location coordinate ingestion and distance estimation.
- PostgreSQL storage modelling.
- Kafka replay producer/consumer for simulated live telemetry.
- Anomaly detection, FastAPI service, dashboard, Prometheus/Grafana monitoring, and Docker Compose setup.

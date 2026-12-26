# Data Dictionary

This document covers the canonical processed schema and driver metadata schema written under `data/processed/`. Raw extracts under `data/raw/` keep the original provider column names and types unchanged.

Schema version: `1.0.0`

## Raw vs Processed Data

- **Raw (`data/raw/`)**: single-driver extracts written as returned by OpenF1 or FastF1. OpenF1 uses snake_case fields, ISO-8601 string timestamps (`date`), and integer brake values (`0`/`100`). FastF1 uses mixed-case fields (`Date`, `Speed`, `RPM`, `nGear`, `Throttle`, `Brake`, `DRS`) and boolean brake values.
- **Processed (`data/processed/`)**: session-level canonical telemetry combining all participating drivers into one schema with UTC timestamps, nullable typed columns, and a separate driver metadata table.

## Canonical Telemetry Schema

Written to `data/processed/<season>_<event>_<session>_telemetry.parquet`.

| Column | Dtype | Description | Notes |
| --- | --- | --- | --- |
| `timestamp` | `datetime64[ns, UTC]` | Sample timestamp in UTC | Naive FastF1 timestamps are localized as UTC; ISO-8601 strings are parsed as UTC. |
| `session_key` | `Int64` | Session identifier | Populated from source or session config fallback. |
| `meeting_key` | `Int64` | Meeting (event) identifier | Populated from source or session config fallback. |
| `driver_number` | `Int64` | Car number for the driver | Joins to driver metadata. |
| `speed_kph` | `Float64` | Vehicle speed in km/h | Negative values are flagged as errors in quality checks. |
| `rpm` | `Int64` | Engine RPM | Negative values are flagged as errors. Non-integer inputs become null instead of rounding. |
| `gear` | `Int64` | Selected gear | Values outside `0` to `8` are flagged as warnings. |
| `throttle_pct` | `Float64` | Throttle percentage | Values outside `0` to `100` are flagged as warnings. |
| `brake_pressed` | `boolean` | Brake application status | OpenF1 `0` -> `False`, `>0` -> `True`; FastF1 booleans preserved; nulls stay `pd.NA`. |
| `drs_status` | `Int64` | Original DRS status code | Raw integer code preserved rather than collapsing to a boolean. |
| `source` | `string` | Source provider (`openf1` or `fastf1`) | Preserved for traceability across mixed-source pipelines. |

## Driver Metadata Schema

Written separately to `data/processed/<season>_<event>_<session>_drivers.parquet` so repeated driver attributes are not duplicated across hundreds of thousands of telemetry rows.

| Column | Dtype | Description |
| --- | --- | --- |
| `driver_number` | `Int64` | Car number (deduplicated key within a session) |
| `full_name` | `string` | Driver full name, if provided |
| `name_acronym` | `string` | Three-letter driver code, uppercased |
| `team_name` | `string` | Team name, if provided |
| `team_colour` | `string` | Hex team color without `#`, uppercased |
| `session_key` | `Int64` | Session identifier |
| `meeting_key` | `Int64` | Meeting identifier |

## Embedded Parquet Metadata

Processed Parquet files store JSON metadata under the schema key `telemetry_platform_metadata`, including `dataset_type`, `schema_version`, `season`, `event`, `session`, `source`, `session_key`, `meeting_key`, `driver_count`, `row_count`, `column_count`, and `extracted_at_utc`.

## Out of Scope: Distance and Location

OpenF1 `car_data` does not provide a `Distance` field, and this milestone does not fabricate track distance. The OpenF1 `/location` endpoint provides approximate `x`, `y`, and `z` track coordinates, which require separate processing and remain deferred to a later milestone.

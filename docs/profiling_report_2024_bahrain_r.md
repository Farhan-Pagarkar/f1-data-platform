# Telemetry Profiling Report

## Dataset Metadata

- **season**: `2024`
- **event**: `Bahrain Grand Prix`
- **session**: `R`
- **driver**: `VER`
- **source**: `openf1`
- **parquet_path**: `data/raw/2024_bahrain-grand-prix_r_ver.parquet`

## Summary

- **Total rows**: `22,197`
- **Total columns**: `10`
- **Exact duplicate rows**: `0`
- **Empty dataset**: `False`
- **Expected columns missing**: `['Distance']`

## Schema and Missing Values

| Column | Dtype | Missing | Missing % | Key Column |
| --- | --- | ---: | ---: | :---: |
| `date` | `str` | 0 | 0.00% | Yes |
| `session_key` | `int64` | 0 | 0.00% | No |
| `throttle` | `int64` | 0 | 0.00% | Yes |
| `brake` | `int64` | 0 | 0.00% | Yes |
| `rpm` | `int64` | 0 | 0.00% | Yes |
| `speed` | `int64` | 0 | 0.00% | Yes |
| `driver_number` | `int64` | 0 | 0.00% | No |
| `meeting_key` | `int64` | 0 | 0.00% | No |
| `n_gear` | `int64` | 0 | 0.00% | Yes |
| `drs` | `int64` | 0 | 0.00% | Yes |

## Timestamp and Sampling Frequency

| Column | Start | End | Duration (s) | Monotonic | Duplicates | Median Δ (ms) | Est. Hz | P95 Δ (ms) | Max Δ (ms) |
| --- | --- | --- | ---: | :---: | ---: | ---: | ---: | ---: | ---: |
| `date` | `2024-03-02T15:00:00.068000+00:00` | `2024-03-02T16:39:15.007000+00:00` | 5954.939 | True | 0 | 240.0 | 4.17 | 440.0 | 1320.0 |

## Key Telemetry Column Statistics

- **`speed`**: dtype=int64, non_null=22197, min=0.0, median=203.0, mean=191.031, max=324.0
- **`rpm`**: dtype=int64, non_null=22197, min=0.0, median=10507.0, mean=9600.417, max=12368.0
- **`n_gear`**: dtype=int64, non_null=22197, min=0.0, median=5.0, mean=4.953, max=8.0
- **`throttle`**: dtype=int64, non_null=22197, min=0.0, median=89.0, mean=61.256, max=100.0
- **`brake`**: dtype=int64, non_null=22197, min=0.0, median=0.0, mean=20.291, max=100.0
- **`drs`**: dtype=int64, non_null=22197, min=0.0, median=0.0, mean=0.124, max=14.0
- **`date`**: dtype=str, non_null=22197, min=2024-03-02T15:00:00.068000+00:00, max=2024-03-02T16:39:15.007000+00:00

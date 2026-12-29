# Telemetry Anomaly Rules

The stream processor (`f1-process consume`) evaluates deterministic range checks on each structurally valid event from `f1.telemetry.raw`. It does not modify or drop source telemetry values.

## Structural Failures vs Quality Anomalies

- **Structural failures** (routed to `f1.telemetry.dead-letter`): malformed JSON, missing required fields, invalid timestamps, empty `event_id`, wrong field types, or unsupported `schema_version`.
- **Quality anomalies** (still emitted to `f1.telemetry.processed` with quality metadata, plus one event per triggered rule on `f1.telemetry.anomalies`):

| Rule ID | Severity | Condition | Expected Range |
| --- | --- | --- | --- |
| `NEGATIVE_SPEED` | `error` | `speed_kph < 0` | `{"min": 0}` |
| `NEGATIVE_RPM` | `error` | `rpm < 0` | `{"min": 0}` |
| `GEAR_OUT_OF_RANGE` | `warning` | `gear < 0` or `gear > 8` | `{"min": 0, "max": 8}` |
| `THROTTLE_OUT_OF_RANGE` | `warning` | `throttle_pct < 0` or `throttle_pct > 100` | `{"min": 0, "max": 100}` |

## Severity Levels

- **`warning`**: Out-of-range reading that may come from upstream sensor encoding, calibration, or brief telemetry artifacts. Kept in the processed stream for review.
- **`error`**: Physically impossible reading (negative speed or negative RPM). Kept in the processed stream with `quality_status: "error"` so downstream consumers can filter or investigate it explicitly.

## Processed Event Quality Status

- `ok`: zero triggered rules.
- `warning`: one or more `warning` rules triggered, no `error` rules.
- `error`: one or more `error` rules triggered.

Each anomaly carries a deterministic `anomaly_id` computed as the SHA-256 hex digest of `<event_id>:<rule_id>`.

## Known Bahrain 2024 Race Observations

In the 2024 Bahrain Grand Prix Race OpenF1 dataset (`session_key = 9472`, 443,940 rows):
- `THROTTLE_OUT_OF_RANGE`: `1,406` rows with `throttle_pct = 104.0` across 9 drivers (`#2, #3, #4, #20, #22, #23, #24, #27, #81`).
- `GEAR_OUT_OF_RANGE`: `54` rows with `gear` values from `9` to `75` for driver `#2` (`SAR`) while stopped or moving slowly around `2024-03-02 15:19:42Z`.

These anomalies flag questionable telemetry values for investigation. They are not treated as proof of mechanical failure.

## Limitations

- Rules are stateless single-event bounds checks. Sudden spikes, flatlined sensors, impossible acceleration deltas, and cross-driver inconsistencies are not checked yet.
- Reverse gear (`-1`) would currently trigger `GEAR_OUT_OF_RANGE` as a warning.
- No ML-based anomaly detection is implemented.

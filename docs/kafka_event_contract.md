# Kafka Event Contract

This document defines the JSON message format, partitioning key, topic settings, and delivery semantics used by `f1-kafka` and `f1-stream`.

Schema version: `1.0.0`

## Topic Configuration

Primary topic: `f1.telemetry.raw`

- **Partitions**: `4` (allows parallel consumer testing within a single group without adding excessive metadata overhead on a laptop).
- **Replication factor**: `1` (required for a single-broker local KRaft container).
- **Retention**: `604800000` ms (7 days by default; configurable via `KAFKA_RETENTION_MS` or `--retention-ms`). Keeps replayed sessions available for inspection without unbounded disk growth.
- **Auto-creation**: Disabled in `docker-compose.yml` (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`) so topics are created explicitly via `f1-kafka topics`.

## Partitioning and Ordering

- **Message key**: `<session_key>:<driver_number>` (UTF-8 string, for example `9472:1`).
- **Kafka record timestamp**: Source telemetry event timestamp in Unix epoch milliseconds.
- **Ordering guarantee**: All events for the same driver within a session hash to the same partition, preserving per-driver ordering within that partition. Events are **not** globally ordered across partitions.

## Event Payload (JSON)

Encoding: UTF-8 JSON with `allow_nan=False`. `NaN` and `Infinity` are rejected during both serialization and deserialization.

| Field | JSON Type | Nullable | Description |
| --- | --- | :---: | --- |
| `event_id` | `string` | No | SHA-256 hex digest of `<session_key>:<driver_number>:<timestamp_iso>` |
| `schema_version` | `string` | No | Event contract version (`"1.0.0"`) |
| `timestamp` | `string` | No | ISO-8601 UTC timestamp |
| `session_key` | `integer` | No | Session identifier |
| `meeting_key` | `integer` | Yes | Meeting identifier |
| `driver_number` | `integer` | No | Car number |
| `speed_kph` | `number` | Yes | Speed in km/h |
| `rpm` | `integer` | Yes | Engine RPM |
| `gear` | `integer` | Yes | Selected gear |
| `throttle_pct` | `number` | Yes | Throttle percentage (upstream values such as `104.0` preserved) |
| `brake_pressed` | `boolean` | Yes | Normalized brake status |
| `drs_status` | `integer` | Yes | Original DRS status code |
| `source` | `string` | No | Upstream provider (`"openf1"` or `"fastf1"`) |

Example event from the 2024 Bahrain Grand Prix Race:

```json
{
  "event_id": "dc01f9165c2bb9085a9cee557ee17ea4b4d3b320933020542d8966f1f63803a2",
  "schema_version": "1.0.0",
  "timestamp": "2024-03-02T15:00:00.068000+00:00",
  "session_key": 9472,
  "meeting_key": 1229,
  "driver_number": 1,
  "speed_kph": 0.0,
  "rpm": 9871,
  "gear": 1,
  "throttle_pct": 19.0,
  "brake_pressed": false,
  "drs_status": 1,
  "source": "openf1"
}
```

## Delivery Semantics

- **Producer**: Configured with `acks="all"`, `enable.idempotence=True`, `retries=5`, `linger.ms=10`, and `compression.type="snappy"`. Handles `BufferError` backpressure by polling until queue space opens, tracks delivery callbacks, and flushes before exit.
- **What idempotence covers (and does not)**: Producer idempotence prevents duplicate broker writes caused by retries within a single producer session. It does **not** make re-running `f1-stream replay` across the same dataset globally exactly-once. Downstream consumers can use the deterministic `event_id` to deduplicate repeated replays.
- **Consumer**: Runs with `enable.auto.commit=False`. Offsets are committed synchronously only after JSON decoding and schema validation pass. Malformed or invalid events are counted as rejected and are not committed.
- **Processor DLQ vs Sink DLQ**:
  - `f1.telemetry.dead-letter`: invalid raw messages rejected by `f1-process` (from `f1.telemetry.raw`). Persisted into `telemetry_dead_letters` by `f1-sink`.
  - `f1.telemetry.sink-dead-letter`: permanently invalid messages rejected by `f1-sink` (malformed JSON, missing required fields, invalid timestamps, bad field types, or malformed records arriving on `f1.telemetry.dead-letter`). Routing invalid DLQ records to this separate topic prevents DLQ loops.
  - Both DLQs use `dead_letter_id = SHA-256(<original_topic>:<original_partition>:<original_offset>)`. Transient DB errors are retried with bounded exponential backoff, rolled back, and never sent to `f1.telemetry.sink-dead-letter`.

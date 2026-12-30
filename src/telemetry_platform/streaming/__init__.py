"""Kafka streaming replay, processing, anomaly detection, and sink modules."""

from telemetry_platform.streaming.anomalies import (
    SUPPORTED_SCHEMA_VERSIONS,
    build_anomaly_id,
    build_dead_letter_event,
    build_dead_letter_id,
    check_signal_anomalies,
    enrich_processed_event,
    serialize_json_message,
)
from telemetry_platform.streaming.config import KafkaConfig, load_kafka_config
from telemetry_platform.streaming.consumer import ConsumerStats, consume_telemetry
from telemetry_platform.streaming.events import (
    EVENT_FIELDS,
    EVENT_SCHEMA_VERSION,
    build_event_id,
    build_message_key,
    deserialize_event,
    row_to_event,
    serialize_event,
    timestamp_to_epoch_ms,
    timestamp_to_iso_utc,
    validate_event,
)
from telemetry_platform.streaming.processor import (
    ProcessingOutcome,
    ProcessorStats,
    process_raw_message,
    run_processor,
)
from telemetry_platform.streaming.producer import (
    ReplayStats,
    compute_replay_delay_seconds,
    load_replay_dataframe,
    replay_telemetry,
    validate_replay_speed,
)
from telemetry_platform.streaming.sink import (
    PermanentMessageError,
    SinkStats,
    run_postgres_sink,
    validate_sink_payload,
)
from telemetry_platform.streaming.topics import ensure_topics

__all__ = [
    "ConsumerStats",
    "EVENT_FIELDS",
    "EVENT_SCHEMA_VERSION",
    "KafkaConfig",
    "PermanentMessageError",
    "ProcessingOutcome",
    "ProcessorStats",
    "ReplayStats",
    "SUPPORTED_SCHEMA_VERSIONS",
    "SinkStats",
    "build_anomaly_id",
    "build_dead_letter_event",
    "build_dead_letter_id",
    "build_event_id",
    "build_message_key",
    "check_signal_anomalies",
    "compute_replay_delay_seconds",
    "consume_telemetry",
    "deserialize_event",
    "enrich_processed_event",
    "ensure_topics",
    "load_kafka_config",
    "load_replay_dataframe",
    "process_raw_message",
    "replay_telemetry",
    "row_to_event",
    "run_postgres_sink",
    "run_processor",
    "serialize_event",
    "serialize_json_message",
    "timestamp_to_epoch_ms",
    "timestamp_to_iso_utc",
    "validate_event",
    "validate_replay_speed",
    "validate_sink_payload",
]

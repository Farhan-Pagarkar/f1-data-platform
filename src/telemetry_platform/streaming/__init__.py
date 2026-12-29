"""Kafka streaming replay producer, consumer, and topic management."""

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
from telemetry_platform.streaming.producer import (
    ReplayStats,
    compute_replay_delay_seconds,
    load_replay_dataframe,
    replay_telemetry,
    validate_replay_speed,
)
from telemetry_platform.streaming.topics import ensure_topics

__all__ = [
    "ConsumerStats",
    "EVENT_FIELDS",
    "EVENT_SCHEMA_VERSION",
    "KafkaConfig",
    "ReplayStats",
    "build_event_id",
    "build_message_key",
    "compute_replay_delay_seconds",
    "consume_telemetry",
    "deserialize_event",
    "ensure_topics",
    "load_kafka_config",
    "load_replay_dataframe",
    "replay_telemetry",
    "row_to_event",
    "serialize_event",
    "timestamp_to_epoch_ms",
    "timestamp_to_iso_utc",
    "validate_event",
    "validate_replay_speed",
]

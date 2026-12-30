"""Centralized Kafka configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from dotenv import load_dotenv

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TELEMETRY_TOPIC = "f1.telemetry.raw"
DEFAULT_PROCESSED_TOPIC = "f1.telemetry.processed"
DEFAULT_ANOMALIES_TOPIC = "f1.telemetry.anomalies"
DEFAULT_DEAD_LETTER_TOPIC = "f1.telemetry.dead-letter"
DEFAULT_SINK_DEAD_LETTER_TOPIC = "f1.telemetry.sink-dead-letter"
DEFAULT_GROUP_ID = "f1-telemetry-monitor"
DEFAULT_AUTO_OFFSET_RESET = "earliest"
DEFAULT_PARTITIONS = 4
DEFAULT_REPLICATION_FACTOR = 1
# 7 days keeps replayed race sessions inspectable locally without unbounded disk use.
DEFAULT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
DEFAULT_REQUEST_TIMEOUT_MS = 10000
DEFAULT_SOCKET_TIMEOUT_MS = 10000
DEFAULT_PRODUCER_ACKS = "all"
DEFAULT_PRODUCER_RETRIES = 5
DEFAULT_PRODUCER_LINGER_MS = 10
DEFAULT_PRODUCER_COMPRESSION = "snappy"


@dataclass(frozen=True)
class KafkaConfig:
    """Configuration for Kafka admin, producer, and consumer clients."""

    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS
    topic: str = DEFAULT_TELEMETRY_TOPIC
    processed_topic: str = DEFAULT_PROCESSED_TOPIC
    anomalies_topic: str = DEFAULT_ANOMALIES_TOPIC
    dead_letter_topic: str = DEFAULT_DEAD_LETTER_TOPIC
    sink_dead_letter_topic: str = DEFAULT_SINK_DEAD_LETTER_TOPIC
    group_id: str = DEFAULT_GROUP_ID
    auto_offset_reset: str = DEFAULT_AUTO_OFFSET_RESET
    partitions: int = DEFAULT_PARTITIONS
    replication_factor: int = DEFAULT_REPLICATION_FACTOR
    retention_ms: int = DEFAULT_RETENTION_MS
    request_timeout_ms: int = DEFAULT_REQUEST_TIMEOUT_MS
    socket_timeout_ms: int = DEFAULT_SOCKET_TIMEOUT_MS
    acks: str = DEFAULT_PRODUCER_ACKS
    enable_idempotence: bool = True
    retries: int = DEFAULT_PRODUCER_RETRIES
    linger_ms: int = DEFAULT_PRODUCER_LINGER_MS
    compression_type: str = DEFAULT_PRODUCER_COMPRESSION

    def __post_init__(self) -> None:
        if not self.bootstrap_servers or not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must be a non-empty string")
        for attr in (
            "topic",
            "processed_topic",
            "anomalies_topic",
            "dead_letter_topic",
            "sink_dead_letter_topic",
        ):
            val = getattr(self, attr)
            if not val or not str(val).strip():
                raise ValueError(f"{attr} must be a non-empty string")
            object.__setattr__(self, attr, str(val).strip())
        if not self.group_id or not self.group_id.strip():
            raise ValueError("group_id must be a non-empty string")
        if self.auto_offset_reset not in {"earliest", "latest"}:
            raise ValueError(
                f"auto_offset_reset must be 'earliest' or 'latest', got {self.auto_offset_reset!r}"
            )
        if self.partitions < 1:
            raise ValueError(f"partitions must be >= 1, got {self.partitions}")
        if self.replication_factor < 1:
            raise ValueError(f"replication_factor must be >= 1, got {self.replication_factor}")
        if self.retention_ms <= 0:
            raise ValueError(f"retention_ms must be > 0, got {self.retention_ms}")
        if self.request_timeout_ms <= 0:
            raise ValueError(f"request_timeout_ms must be > 0, got {self.request_timeout_ms}")
        if self.retries < 0:
            raise ValueError(f"retries must be >= 0, got {self.retries}")
        if self.enable_idempotence and self.acks != "all":
            raise ValueError("enable_idempotence=True requires acks='all'")

        object.__setattr__(self, "bootstrap_servers", self.bootstrap_servers.strip())
        object.__setattr__(self, "group_id", self.group_id.strip())

    def required_topics(self) -> tuple[str, ...]:
        """Return unique topic names required for ingestion, processing, and storage."""
        ordered = (
            self.topic,
            self.processed_topic,
            self.anomalies_topic,
            self.dead_letter_topic,
            self.sink_dead_letter_topic,
        )
        return tuple(dict.fromkeys(ordered))

    def to_admin_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "socket.timeout.ms": self.socket_timeout_ms,
        }

    def to_producer_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "acks": self.acks,
            "enable.idempotence": self.enable_idempotence,
            "retries": self.retries,
            "linger.ms": self.linger_ms,
            "compression.type": self.compression_type,
            "request.timeout.ms": self.request_timeout_ms,
            "socket.timeout.ms": self.socket_timeout_ms,
            "message.timeout.ms": max(self.request_timeout_ms * 3, 30000),
        }

    def to_consumer_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            # Offsets are committed explicitly after output delivery or DB commit succeeds.
            "enable.auto.commit": False,
            "socket.timeout.ms": self.socket_timeout_ms,
        }


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes"}:
        return True
    if lowered in {"0", "false", "no"}:
        return False
    raise ValueError(f"Invalid boolean environment value: {value!r}")


def load_kafka_config(
    *,
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    processed_topic: str | None = None,
    anomalies_topic: str | None = None,
    dead_letter_topic: str | None = None,
    sink_dead_letter_topic: str | None = None,
    group_id: str | None = None,
    auto_offset_reset: str | None = None,
    partitions: int | None = None,
    replication_factor: int | None = None,
    retention_ms: int | None = None,
    request_timeout_ms: int | None = None,
    dotenv_path: str | None = None,
) -> KafkaConfig:
    """Build a KafkaConfig from explicit args, environment variables, and defaults."""
    load_dotenv(dotenv_path=dotenv_path)

    return KafkaConfig(
        bootstrap_servers=bootstrap_servers
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
        topic=topic or os.getenv("KAFKA_TELEMETRY_TOPIC", DEFAULT_TELEMETRY_TOPIC),
        processed_topic=processed_topic
        or os.getenv("KAFKA_PROCESSED_TOPIC", DEFAULT_PROCESSED_TOPIC),
        anomalies_topic=anomalies_topic
        or os.getenv("KAFKA_ANOMALIES_TOPIC", DEFAULT_ANOMALIES_TOPIC),
        dead_letter_topic=dead_letter_topic
        or os.getenv("KAFKA_DEAD_LETTER_TOPIC", DEFAULT_DEAD_LETTER_TOPIC),
        sink_dead_letter_topic=sink_dead_letter_topic
        or os.getenv("KAFKA_SINK_DEAD_LETTER_TOPIC", DEFAULT_SINK_DEAD_LETTER_TOPIC),
        group_id=group_id or os.getenv("KAFKA_GROUP_ID", DEFAULT_GROUP_ID),
        auto_offset_reset=auto_offset_reset
        or os.getenv("KAFKA_AUTO_OFFSET_RESET", DEFAULT_AUTO_OFFSET_RESET),
        partitions=partitions
        if partitions is not None
        else int(os.getenv("KAFKA_PARTITIONS", str(DEFAULT_PARTITIONS))),
        replication_factor=replication_factor
        if replication_factor is not None
        else int(os.getenv("KAFKA_REPLICATION_FACTOR", str(DEFAULT_REPLICATION_FACTOR))),
        retention_ms=retention_ms
        if retention_ms is not None
        else int(os.getenv("KAFKA_RETENTION_MS", str(DEFAULT_RETENTION_MS))),
        request_timeout_ms=request_timeout_ms
        if request_timeout_ms is not None
        else int(os.getenv("KAFKA_REQUEST_TIMEOUT_MS", str(DEFAULT_REQUEST_TIMEOUT_MS))),
        acks=os.getenv("KAFKA_PRODUCER_ACKS", DEFAULT_PRODUCER_ACKS),
        enable_idempotence=_parse_bool(os.getenv("KAFKA_ENABLE_IDEMPOTENCE"), True),
        retries=int(os.getenv("KAFKA_PRODUCER_RETRIES", str(DEFAULT_PRODUCER_RETRIES))),
        linger_ms=int(os.getenv("KAFKA_PRODUCER_LINGER_MS", str(DEFAULT_PRODUCER_LINGER_MS))),
        compression_type=os.getenv("KAFKA_PRODUCER_COMPRESSION", DEFAULT_PRODUCER_COMPRESSION),
    )

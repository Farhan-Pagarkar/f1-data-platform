"""Kafka consumer that validates replayed telemetry events and tracks throughput."""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import deserialize_event, validate_event

logger = logging.getLogger(__name__)


@dataclass
class ConsumerStats:
    """Summary metrics reported by the telemetry consumer."""

    consumed: int = 0
    rejected: int = 0
    elapsed_seconds: float = 0.0
    last_timestamp: str | None = None
    drivers_seen: set[int] = field(default_factory=set)
    sample_events: list[dict[str, Any]] = field(default_factory=list)
    interrupted: bool = False

    @property
    def messages_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return round(self.consumed / self.elapsed_seconds, 2)


def _build_consumer(config: KafkaConfig) -> Any:
    from confluent_kafka import Consumer

    return Consumer(config.to_consumer_config())


def _is_partition_eof(err: Any) -> bool:
    try:
        from confluent_kafka import KafkaError

        return err.code() == KafkaError._PARTITION_EOF
    except Exception:
        return getattr(err, "code", lambda: None)() == -191


def consume_telemetry(
    config: KafkaConfig,
    *,
    max_messages: int | None = None,
    idle_timeout_s: float | None = None,
    poll_timeout_s: float = 1.0,
    sample_limit: int = 3,
    log_interval_s: float = 5.0,
    consumer: Any = None,
    stop_event: threading.Event | None = None,
) -> ConsumerStats:
    """Consume telemetry events, validate schema, and commit offsets only on valid events."""
    if max_messages is not None and max_messages <= 0:
        raise ValueError(f"max_messages must be > 0, got {max_messages}")
    if idle_timeout_s is not None and idle_timeout_s <= 0:
        raise ValueError(f"idle_timeout_s must be > 0, got {idle_timeout_s}")

    client = consumer or _build_consumer(config)
    stats = ConsumerStats()
    start_wall = time.monotonic()
    last_log = start_wall
    last_message_at = start_wall

    try:
        client.subscribe([config.topic])
        logger.info(
            "Subscribed to topic=%s group_id=%s offset_reset=%s brokers=%s",
            config.topic,
            config.group_id,
            config.auto_offset_reset,
            config.bootstrap_servers,
        )

        while True:
            if stop_event is not None and stop_event.is_set():
                stats.interrupted = True
                logger.info("Consumer interrupted by signal; closing.")
                break

            if max_messages is not None and (stats.consumed + stats.rejected) >= max_messages:
                break

            msg = client.poll(poll_timeout_s)
            now = time.monotonic()

            if msg is None:
                if idle_timeout_s is not None and (now - last_message_at) >= idle_timeout_s:
                    logger.info("No messages received for %.1fs; stopping consumer.", idle_timeout_s)
                    break
                continue

            err = msg.error()
            if err is not None:
                if _is_partition_eof(err):
                    continue
                logger.error("Kafka consumer error: %s", err)
                continue

            last_message_at = now
            raw_value = msg.value()
            try:
                event = deserialize_event(raw_value)
            except (ValueError, UnicodeDecodeError) as exc:
                stats.rejected += 1
                logger.warning(
                    "Rejected malformed JSON message (partition=%s offset=%s): %s",
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                continue

            validation_errors = validate_event(event)
            if validation_errors:
                stats.rejected += 1
                logger.warning(
                    "Rejected invalid event (partition=%s offset=%s): %s",
                    msg.partition(),
                    msg.offset(),
                    "; ".join(validation_errors),
                )
                continue

            stats.consumed += 1
            stats.last_timestamp = event["timestamp"]
            stats.drivers_seen.add(int(event["driver_number"]))
            if len(stats.sample_events) < sample_limit:
                stats.sample_events.append(event)
                logger.info(
                    "Sample event #%d (key=%s): ts=%s speed=%s rpm=%s gear=%s throttle=%s brake=%s drs=%s",
                    len(stats.sample_events),
                    msg.key().decode("utf-8", errors="replace") if msg.key() else "",
                    event["timestamp"],
                    event["speed_kph"],
                    event["rpm"],
                    event["gear"],
                    event["throttle_pct"],
                    event["brake_pressed"],
                    event["drs_status"],
                )

            # Commit only after deserialization and validation succeed.
            client.commit(message=msg, asynchronous=False)

            if log_interval_s > 0 and (now - last_log) >= log_interval_s:
                elapsed = max(now - start_wall, 1e-6)
                logger.info(
                    "Consumer stats: consumed=%d rejected=%d rate=%.1f msg/s drivers=%d last_ts=%s",
                    stats.consumed,
                    stats.rejected,
                    stats.consumed / elapsed,
                    len(stats.drivers_seen),
                    stats.last_timestamp,
                )
                last_log = now
    finally:
        client.close()
        stats.elapsed_seconds = round(time.monotonic() - start_wall, 3)

    logger.info(
        "Consumer finished: consumed=%d rejected=%d rate=%.1f msg/s drivers=%d last_ts=%s elapsed=%.2fs",
        stats.consumed,
        stats.rejected,
        stats.messages_per_second,
        len(stats.drivers_seen),
        stats.last_timestamp,
        stats.elapsed_seconds,
    )
    return stats

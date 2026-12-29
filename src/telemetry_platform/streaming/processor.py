"""Kafka stream processor: validate, enrich, detect anomalies, and route dead letters."""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from typing import Any

from telemetry_platform.streaming.anomalies import (
    SUPPORTED_SCHEMA_VERSIONS,
    build_dead_letter_event,
    check_signal_anomalies,
    enrich_processed_event,
    serialize_json_message,
)
from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import (
    build_message_key,
    deserialize_event,
    timestamp_to_epoch_ms,
    validate_event,
)

logger = logging.getLogger(__name__)


@dataclass
class ProcessorStats:
    """Summary metrics for the stream processing service."""

    received: int = 0
    processed: int = 0
    anomalies_generated: int = 0
    dead_lettered: int = 0
    delivery_failures: int = 0
    elapsed_seconds: float = 0.0
    last_timestamp: str | None = None
    interrupted: bool = False

    @property
    def messages_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return round(self.processed / self.elapsed_seconds, 2)


@dataclass(frozen=True)
class ProcessingOutcome:
    """Result of classifying and transforming a single raw Kafka message."""

    kind: str  # "valid" or "dead_letter"
    processed_event: dict[str, Any] | None = None
    anomaly_events: tuple[dict[str, Any], ...] = ()
    dead_letter_event: dict[str, Any] | None = None


def _decode_key(raw_key: bytes | str | None) -> str | None:
    if raw_key is None:
        return None
    if isinstance(raw_key, bytes):
        return raw_key.decode("utf-8", errors="replace")
    return str(raw_key)


def _decode_payload_text(raw_value: bytes | str | None) -> str:
    if raw_value is None:
        return ""
    if isinstance(raw_value, bytes):
        return raw_value.decode("utf-8", errors="replace")
    return str(raw_value)


def process_raw_message(
    msg: Any,
    *,
    processed_at: str | None = None,
) -> ProcessingOutcome:
    """Validate and transform one raw Kafka message without altering source signal values."""
    raw_value = msg.value()
    raw_key = _decode_key(msg.key())
    payload_text = _decode_payload_text(raw_value)

    def _dlq(category: str, details: list[str]) -> ProcessingOutcome:
        return ProcessingOutcome(
            kind="dead_letter",
            dead_letter_event=build_dead_letter_event(
                original_topic=msg.topic(),
                original_partition=int(msg.partition()),
                original_offset=int(msg.offset()),
                original_key=raw_key,
                original_payload=payload_text,
                error_category=category,
                error_details=details,
                received_at=processed_at,
            ),
        )

    if raw_value is None:
        return _dlq("malformed_json", ["Message payload is empty/null."])

    try:
        event = deserialize_event(raw_value)
    except (ValueError, UnicodeDecodeError) as exc:
        return _dlq("malformed_json", [str(exc)])

    errors = validate_event(event)
    if errors:
        return _dlq("schema_validation_failed", errors)

    schema_version = event.get("schema_version")
    if schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        return _dlq(
            "unsupported_schema_version",
            [
                f"Unsupported schema_version {schema_version!r}; "
                f"supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            ],
        )

    anomalies = check_signal_anomalies(event, detected_at=processed_at)
    processed = enrich_processed_event(event, anomalies, processed_at=processed_at)
    return ProcessingOutcome(
        kind="valid",
        processed_event=processed,
        anomaly_events=tuple(anomalies),
    )


def _is_partition_eof(err: Any) -> bool:
    try:
        from confluent_kafka import KafkaError

        return err.code() == KafkaError._PARTITION_EOF
    except Exception:
        return getattr(err, "code", lambda: None)() == -191


def _build_consumer(config: KafkaConfig) -> Any:
    from confluent_kafka import Consumer

    return Consumer(config.to_consumer_config())


def _build_producer(config: KafkaConfig) -> Any:
    from confluent_kafka import Producer

    return Producer(config.to_producer_config())


def _produce_with_backpressure(
    producer: Any,
    *,
    topic: str,
    key: bytes | None,
    value: bytes,
    timestamp: int | None,
    on_delivery: Any,
    stop_event: threading.Event | None,
) -> bool:
    while True:
        try:
            kwargs: dict[str, Any] = {
                "topic": topic,
                "key": key,
                "value": value,
                "on_delivery": on_delivery,
            }
            if timestamp is not None:
                kwargs["timestamp"] = timestamp
            producer.produce(**kwargs)
            return True
        except BufferError:
            producer.poll(0.1)
            if stop_event is not None and stop_event.is_set():
                return False


def _flush_and_commit_batch(
    *,
    batch_messages: list[Any],
    batch_state: dict[str, int],
    producer: Any,
    consumer: Any,
    stats: ProcessorStats,
    flush_timeout_s: float,
) -> None:
    """Confirm all batch output deliveries before committing the batch's source offsets."""
    if not batch_messages:
        return

    remaining = producer.flush(flush_timeout_s)
    failed_in_batch = batch_state["failed"]
    expected = batch_state["expected"]
    delivered = batch_state["delivered"]

    if remaining > 0 or failed_in_batch > 0 or delivered < expected:
        unconfirmed = max(expected - delivered, remaining)
        stats.delivery_failures += max(failed_in_batch, unconfirmed)
        logger.error(
            "Batch output delivery incomplete (expected=%d delivered=%d failed=%d remaining=%d); "
            "leaving %d source offsets uncommitted.",
            expected,
            delivered,
            failed_in_batch,
            remaining,
            len(batch_messages),
        )
        batch_messages.clear()
        return

    # Commit the highest message offset per (topic, partition) in the confirmed batch.
    latest_by_partition: dict[tuple[str, int], Any] = {}
    for src_msg in batch_messages:
        part_key = (src_msg.topic(), int(src_msg.partition()))
        current = latest_by_partition.get(part_key)
        if current is None or int(src_msg.offset()) > int(current.offset()):
            latest_by_partition[part_key] = src_msg

    for src_msg in latest_by_partition.values():
        consumer.commit(message=src_msg, asynchronous=False)

    batch_messages.clear()


def run_processor(
    config: KafkaConfig,
    *,
    batch_size: int = 50,
    max_messages: int | None = None,
    idle_timeout_s: float | None = None,
    poll_timeout_s: float = 1.0,
    log_interval_s: float = 5.0,
    consumer: Any = None,
    producer: Any = None,
    stop_event: threading.Event | None = None,
) -> ProcessorStats:
    """Consume raw telemetry events, route outputs, and commit offsets after delivery."""
    if batch_size <= 0:
        raise ValueError(f"batch_size must be > 0, got {batch_size}")
    if max_messages is not None and max_messages <= 0:
        raise ValueError(f"max_messages must be > 0, got {max_messages}")
    if idle_timeout_s is not None and idle_timeout_s <= 0:
        raise ValueError(f"idle_timeout_s must be > 0, got {idle_timeout_s}")

    in_client = consumer or _build_consumer(config)
    out_client = producer or _build_producer(config)
    flush_timeout_s = max(config.request_timeout_ms / 1000.0, 10.0)

    stats = ProcessorStats()
    start_wall = time.monotonic()
    last_log = start_wall
    last_message_at = start_wall

    batch_messages: list[Any] = []
    batch_state = {"expected": 0, "delivered": 0, "failed": 0}

    def _reset_batch_state() -> None:
        batch_state["expected"] = 0
        batch_state["delivered"] = 0
        batch_state["failed"] = 0

    def _on_delivery(err: Any, msg: Any) -> None:
        if err is not None:
            batch_state["failed"] += 1
            logger.error("Processor output delivery failed: %s", err)
        else:
            batch_state["delivered"] += 1

    try:
        in_client.subscribe([config.topic])
        logger.info(
            "Processor subscribed to %s (group_id=%s) -> processed=%s anomalies=%s dlq=%s",
            config.topic,
            config.group_id,
            config.processed_topic,
            config.anomalies_topic,
            config.dead_letter_topic,
        )

        while True:
            if stop_event is not None and stop_event.is_set():
                stats.interrupted = True
                logger.info("Processor interrupted by signal; flushing current batch.")
                break

            if max_messages is not None and stats.received >= max_messages:
                break

            msg = in_client.poll(poll_timeout_s)
            now = time.monotonic()

            if msg is None:
                if batch_messages:
                    _flush_and_commit_batch(
                        batch_messages=batch_messages,
                        batch_state=batch_state,
                        producer=out_client,
                        consumer=in_client,
                        stats=stats,
                        flush_timeout_s=flush_timeout_s,
                    )
                    _reset_batch_state()
                if idle_timeout_s is not None and (now - last_message_at) >= idle_timeout_s:
                    logger.info("No messages received for %.1fs; stopping processor.", idle_timeout_s)
                    break
                continue

            err = msg.error()
            if err is not None:
                if _is_partition_eof(err):
                    continue
                logger.error("Kafka processor consumer error: %s", err)
                continue

            last_message_at = now
            stats.received += 1
            outcome = process_raw_message(msg)

            if outcome.kind == "dead_letter" and outcome.dead_letter_event is not None:
                dlq_key = (
                    outcome.dead_letter_event["original_key"].encode("utf-8")
                    if outcome.dead_letter_event["original_key"] is not None
                    else None
                )
                ok = _produce_with_backpressure(
                    out_client,
                    topic=config.dead_letter_topic,
                    key=dlq_key,
                    value=serialize_json_message(outcome.dead_letter_event),
                    timestamp=None,
                    on_delivery=_on_delivery,
                    stop_event=stop_event,
                )
                if not ok:
                    stats.interrupted = True
                    break
                batch_state["expected"] += 1
                stats.dead_lettered += 1
            elif outcome.processed_event is not None:
                proc = outcome.processed_event
                msg_key = build_message_key(proc["session_key"], proc["driver_number"]).encode(
                    "utf-8"
                )
                src_ts_ms = timestamp_to_epoch_ms(proc["timestamp"])
                ok = _produce_with_backpressure(
                    out_client,
                    topic=config.processed_topic,
                    key=msg_key,
                    value=serialize_json_message(proc),
                    timestamp=src_ts_ms,
                    on_delivery=_on_delivery,
                    stop_event=stop_event,
                )
                if not ok:
                    stats.interrupted = True
                    break
                batch_state["expected"] += 1

                for anomaly in outcome.anomaly_events:
                    ok = _produce_with_backpressure(
                        out_client,
                        topic=config.anomalies_topic,
                        key=msg_key,
                        value=serialize_json_message(anomaly),
                        timestamp=src_ts_ms,
                        on_delivery=_on_delivery,
                        stop_event=stop_event,
                    )
                    if not ok:
                        stats.interrupted = True
                        break
                    batch_state["expected"] += 1
                    stats.anomalies_generated += 1

                if stats.interrupted:
                    break

                stats.processed += 1
                stats.last_timestamp = proc["timestamp"]

            batch_messages.append(msg)
            out_client.poll(0)

            if len(batch_messages) >= batch_size:
                _flush_and_commit_batch(
                    batch_messages=batch_messages,
                    batch_state=batch_state,
                    producer=out_client,
                    consumer=in_client,
                    stats=stats,
                    flush_timeout_s=flush_timeout_s,
                )
                _reset_batch_state()

            if log_interval_s > 0 and (now - last_log) >= log_interval_s:
                elapsed = max(now - start_wall, 1e-6)
                logger.info(
                    "Processor stats: received=%d processed=%d anomalies=%d dlq=%d "
                    "delivery_failures=%d rate=%.1f msg/s last_ts=%s",
                    stats.received,
                    stats.processed,
                    stats.anomalies_generated,
                    stats.dead_lettered,
                    stats.delivery_failures,
                    stats.processed / elapsed,
                    stats.last_timestamp,
                )
                last_log = now

        _flush_and_commit_batch(
            batch_messages=batch_messages,
            batch_state=batch_state,
            producer=out_client,
            consumer=in_client,
            stats=stats,
            flush_timeout_s=flush_timeout_s,
        )
        _reset_batch_state()
    finally:
        in_client.close()
        stats.elapsed_seconds = round(time.monotonic() - start_wall, 3)

    logger.info(
        "Processor finished: received=%d processed=%d anomalies=%d dlq=%d "
        "delivery_failures=%d rate=%.1f msg/s last_ts=%s elapsed=%.2fs",
        stats.received,
        stats.processed,
        stats.anomalies_generated,
        stats.dead_lettered,
        stats.delivery_failures,
        stats.messages_per_second,
        stats.last_timestamp,
        stats.elapsed_seconds,
    )
    return stats

"""Kafka-to-PostgreSQL sink with sink DLQ routing, bounded retries, and safe commits."""

from __future__ import annotations

import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import Any

from telemetry_platform.storage.postgres import (
    PostgresConfig,
    connect_postgres,
    insert_dead_letter,
    insert_telemetry_anomaly,
    insert_telemetry_event,
)
from telemetry_platform.streaming.anomalies import (
    build_dead_letter_event,
    serialize_json_message,
)
from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import deserialize_event, timestamp_to_iso_utc

logger = logging.getLogger(__name__)


class PermanentMessageError(ValueError):
    """Raised when a message payload cannot be persisted regardless of retries."""

    def __init__(self, category: str, details: list[str]) -> None:
        self.category = category
        self.details = list(details)
        super().__init__(f"{category}: {'; '.join(details)}")


@dataclass
class SinkStats:
    """Summary metrics for the PostgreSQL sink consumer."""

    consumed: int = 0
    telemetry_inserted: int = 0
    anomalies_inserted: int = 0
    dead_letters_inserted: int = 0
    duplicates_ignored: int = 0
    sink_dead_lettered: int = 0
    dlq_failures: int = 0
    transient_retries: int = 0
    db_failures: int = 0
    elapsed_seconds: float = 0.0
    interrupted: bool = False


def _build_consumer(config: KafkaConfig) -> Any:
    from confluent_kafka import Consumer

    return Consumer(config.to_consumer_config())


def _build_producer(config: KafkaConfig) -> Any:
    from confluent_kafka import Producer

    return Producer(config.to_producer_config())


def _is_partition_eof(err: Any) -> bool:
    try:
        from confluent_kafka import KafkaError

        return err.code() == KafkaError._PARTITION_EOF
    except Exception:
        return getattr(err, "code", lambda: None)() == -191


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_int_or_none(value: Any) -> bool:
    return value is None or _is_int(value)


def _is_number_or_none(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))
    return False


def _check_timestamp(payload: dict[str, Any], field: str, errors: list[str]) -> None:
    try:
        timestamp_to_iso_utc(payload.get(field))
    except ValueError as exc:
        errors.append(f"{field}: {exc}")


def validate_sink_payload(topic: str, payload: Any, config: KafkaConfig) -> None:
    """Validate incoming sink payload structure and field types before DB insertion."""
    if not isinstance(payload, dict):
        raise PermanentMessageError(
            "invalid_payload_structure",
            [f"Expected JSON object, got {type(payload).__name__}"],
        )

    errors: list[str] = []

    if topic == config.processed_topic:
        required = (
            "event_id",
            "session_key",
            "driver_number",
            "timestamp",
            "source",
            "quality_status",
            "quality_flags",
            "processed_at",
        )
        missing = [k for k in required if k not in payload or payload[k] is None]
        if missing:
            raise PermanentMessageError("missing_required_fields", [f"Missing: {missing}"])

        if not _is_non_empty_str(payload["event_id"]):
            errors.append("event_id must be a non-empty string")
        if not _is_int(payload["session_key"]):
            errors.append("session_key must be an integer")
        if not _is_int_or_none(payload.get("meeting_key")):
            errors.append("meeting_key must be an integer or null")
        if not _is_int(payload["driver_number"]):
            errors.append("driver_number must be an integer")
        _check_timestamp(payload, "timestamp", errors)
        _check_timestamp(payload, "processed_at", errors)
        if not _is_number_or_none(payload.get("speed_kph")):
            errors.append("speed_kph must be a finite number or null")
        if not _is_int_or_none(payload.get("rpm")):
            errors.append("rpm must be an integer or null")
        if not _is_int_or_none(payload.get("gear")):
            errors.append("gear must be an integer or null")
        if not _is_number_or_none(payload.get("throttle_pct")):
            errors.append("throttle_pct must be a finite number or null")
        if payload.get("brake_pressed") is not None and not isinstance(payload["brake_pressed"], bool):
            errors.append("brake_pressed must be a boolean or null")
        if not _is_int_or_none(payload.get("drs_status")):
            errors.append("drs_status must be an integer or null")
        if not _is_non_empty_str(payload["source"]):
            errors.append("source must be a non-empty string")
        if not _is_non_empty_str(payload["quality_status"]):
            errors.append("quality_status must be a non-empty string")
        if not isinstance(payload["quality_flags"], list) or not all(
            isinstance(item, str) for item in payload["quality_flags"]
        ):
            errors.append("quality_flags must be a list of strings")

    elif topic == config.anomalies_topic:
        required = (
            "anomaly_id",
            "event_id",
            "session_key",
            "driver_number",
            "timestamp",
            "rule_id",
            "severity",
            "detected_at",
            "description",
        )
        missing = [k for k in required if k not in payload or payload[k] is None]
        if missing:
            raise PermanentMessageError("missing_required_fields", [f"Missing: {missing}"])

        for str_field in ("anomaly_id", "event_id", "rule_id", "severity", "description"):
            if not _is_non_empty_str(payload[str_field]):
                errors.append(f"{str_field} must be a non-empty string")
        if not _is_int(payload["session_key"]):
            errors.append("session_key must be an integer")
        if not _is_int(payload["driver_number"]):
            errors.append("driver_number must be an integer")
        _check_timestamp(payload, "timestamp", errors)
        _check_timestamp(payload, "detected_at", errors)

    elif topic == config.dead_letter_topic:
        required = (
            "dead_letter_id",
            "original_topic",
            "original_partition",
            "original_offset",
            "original_payload",
            "error_category",
            "error_details",
            "received_at",
        )
        missing = [k for k in required if k not in payload or payload[k] is None]
        if missing:
            raise PermanentMessageError("missing_required_fields", [f"Missing: {missing}"])

        for str_field in ("dead_letter_id", "original_topic", "error_category"):
            if not _is_non_empty_str(payload[str_field]):
                errors.append(f"{str_field} must be a non-empty string")
        if not isinstance(payload["original_payload"], str):
            errors.append("original_payload must be a string")
        if payload.get("original_key") is not None and not isinstance(payload["original_key"], str):
            errors.append("original_key must be a string or null")
        if not _is_int(payload["original_partition"]):
            errors.append("original_partition must be an integer")
        if not _is_int(payload["original_offset"]):
            errors.append("original_offset must be an integer")
        if not isinstance(payload["error_details"], list) or not all(
            isinstance(item, str) for item in payload["error_details"]
        ):
            errors.append("error_details must be a list of strings")
        _check_timestamp(payload, "received_at", errors)

    else:
        raise PermanentMessageError(
            "unexpected_topic",
            [f"Unexpected topic received by sink: {topic!r}"],
        )

    if errors:
        category = (
            "invalid_timestamp"
            if all(err.startswith(("timestamp:", "processed_at:", "detected_at:", "received_at:")) for err in errors)
            else "invalid_field_types"
        )
        raise PermanentMessageError(category, errors)


def _persist_message(
    connection: Any,
    topic: str,
    payload: dict[str, Any],
    config: KafkaConfig,
) -> tuple[str, bool]:
    with connection.cursor() as cur:
        if topic == config.processed_topic:
            return "telemetry", insert_telemetry_event(cur, payload)
        if topic == config.anomalies_topic:
            return "anomaly", insert_telemetry_anomaly(cur, payload)
        if topic == config.dead_letter_topic:
            return "dead_letter", insert_dead_letter(cur, payload)
        raise PermanentMessageError(
            "unexpected_topic",
            [f"Unexpected topic received by sink: {topic!r}"],
        )


def _decode_bytes(value: bytes | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _publish_sink_dead_letter(
    producer: Any,
    config: KafkaConfig,
    msg: Any,
    error_category: str,
    error_details: list[str],
    flush_timeout_s: float,
) -> bool:
    """Publish a permanently invalid message to the sink DLQ and confirm delivery."""
    dlq_event = build_dead_letter_event(
        original_topic=msg.topic(),
        original_partition=int(msg.partition()),
        original_offset=int(msg.offset()),
        original_key=_decode_bytes(msg.key()) if hasattr(msg, "key") else None,
        original_payload=_decode_bytes(msg.value()) or "",
        error_category=error_category,
        error_details=error_details,
    )
    delivery = {"delivered": 0, "failed": 0}

    def _on_delivery(err: Any, delivered_msg: Any) -> None:
        if err is not None:
            delivery["failed"] += 1
            logger.error(
                "Sink DLQ delivery failed (origin=%s[%s]@%s): %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                err,
            )
        else:
            delivery["delivered"] += 1

    raw_key = msg.key() if hasattr(msg, "key") else None
    encoded_key = raw_key.encode("utf-8") if isinstance(raw_key, str) else raw_key
    producer.produce(
        topic=config.sink_dead_letter_topic,
        key=encoded_key,
        value=serialize_json_message(dlq_event),
        on_delivery=_on_delivery,
    )
    remaining = producer.flush(flush_timeout_s)
    return remaining == 0 and delivery["failed"] == 0 and delivery["delivered"] == 1


def _wait_backoff(seconds: float, stop_event: threading.Event | None) -> bool:
    """Sleep up to seconds; return True if interrupted by stop_event."""
    if seconds <= 0:
        return bool(stop_event and stop_event.is_set())
    if stop_event is not None:
        return stop_event.wait(seconds)
    time.sleep(seconds)
    return False


def run_postgres_sink(
    kafka_config: KafkaConfig,
    pg_config: PostgresConfig,
    *,
    max_messages: int | None = None,
    idle_timeout_s: float | None = None,
    poll_timeout_s: float = 1.0,
    log_interval_s: float = 5.0,
    max_transient_retries: int = 3,
    retry_backoff_s: float = 0.5,
    max_retry_backoff_s: float = 5.0,
    consumer: Any = None,
    dlq_producer: Any = None,
    connection: Any = None,
    stop_event: threading.Event | None = None,
) -> SinkStats:
    """Consume processed, anomaly, and dead-letter topics and persist them to PostgreSQL.

    Valid messages commit PostgreSQL transactions before committing Kafka offsets.
    Permanently invalid messages are routed to `f1.telemetry.sink-dead-letter` and
    committed only after DLQ delivery confirms. Transient database errors roll back,
    retry with bounded backoff, and never route to the DLQ or advance offsets.
    """
    if max_messages is not None and max_messages <= 0:
        raise ValueError(f"max_messages must be > 0, got {max_messages}")
    if idle_timeout_s is not None and idle_timeout_s <= 0:
        raise ValueError(f"idle_timeout_s must be > 0, got {idle_timeout_s}")
    if max_transient_retries < 0:
        raise ValueError(f"max_transient_retries must be >= 0, got {max_transient_retries}")
    if retry_backoff_s < 0:
        raise ValueError(f"retry_backoff_s must be >= 0, got {retry_backoff_s}")

    topics = [
        kafka_config.processed_topic,
        kafka_config.anomalies_topic,
        kafka_config.dead_letter_topic,
    ]
    in_client = consumer or _build_consumer(kafka_config)
    out_dlq = dlq_producer or _build_producer(kafka_config)
    owns_conn = connection is None
    conn = connection if connection is not None else connect_postgres(pg_config)
    flush_timeout_s = max(kafka_config.request_timeout_ms / 1000.0, 10.0)

    # Track partitions that hit an uncommitted failure so later offsets on that partition never commit ahead.
    blocked_partitions: set[tuple[str, int]] = set()
    stats = SinkStats()
    start_wall = time.monotonic()
    last_log = start_wall
    last_message_at = start_wall

    try:
        in_client.subscribe(topics)
        logger.info(
            "Sink subscribed to %s (group_id=%s) -> postgres=%s:%d/%s, sink_dlq=%s",
            topics,
            kafka_config.group_id,
            pg_config.host,
            pg_config.port,
            pg_config.dbname,
            kafka_config.sink_dead_letter_topic,
        )

        while True:
            if stop_event is not None and stop_event.is_set():
                stats.interrupted = True
                logger.info("Sink interrupted by signal; closing.")
                break

            handled = (
                stats.consumed
                + stats.sink_dead_lettered
                + stats.dlq_failures
                + stats.db_failures
            )
            if max_messages is not None and handled >= max_messages:
                break

            msg = in_client.poll(poll_timeout_s)
            now = time.monotonic()

            if msg is None:
                if idle_timeout_s is not None and (now - last_message_at) >= idle_timeout_s:
                    logger.info("No messages received for %.1fs; stopping sink.", idle_timeout_s)
                    break
                continue

            err = msg.error()
            if err is not None:
                if _is_partition_eof(err):
                    continue
                logger.error("Kafka sink consumer error: %s", err)
                continue

            last_message_at = now
            part_key = (msg.topic(), int(msg.partition()))

            if part_key in blocked_partitions:
                logger.warning(
                    "Skipping offset commit on blocked partition %s[%d] offset=%s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )
                continue

            try:
                raw_value = msg.value()
                if raw_value is None:
                    raise PermanentMessageError("malformed_json", ["Message payload is empty/null."])
                payload = deserialize_event(raw_value)
                validate_sink_payload(msg.topic(), payload, kafka_config)
            except PermanentMessageError as exc:
                delivered = _publish_sink_dead_letter(
                    out_dlq,
                    kafka_config,
                    msg,
                    exc.category,
                    exc.details,
                    flush_timeout_s,
                )
                if delivered:
                    stats.sink_dead_lettered += 1
                    in_client.commit(message=msg, asynchronous=False)
                else:
                    stats.dlq_failures += 1
                    blocked_partitions.add(part_key)
                continue
            except (ValueError, UnicodeDecodeError) as exc:
                delivered = _publish_sink_dead_letter(
                    out_dlq,
                    kafka_config,
                    msg,
                    "malformed_json",
                    [str(exc)],
                    flush_timeout_s,
                )
                if delivered:
                    stats.sink_dead_lettered += 1
                    in_client.commit(message=msg, asynchronous=False)
                else:
                    stats.dlq_failures += 1
                    blocked_partitions.add(part_key)
                continue

            persisted = False
            kind = ""
            inserted = False

            for attempt in range(max_transient_retries + 1):
                try:
                    kind, inserted = _persist_message(conn, msg.topic(), payload, kafka_config)
                    conn.commit()
                    persisted = True
                    break
                except (PermanentMessageError, ValueError, TypeError) as exc:
                    conn.rollback()
                    category = exc.category if isinstance(exc, PermanentMessageError) else "db_payload_conversion_error"
                    details = exc.details if isinstance(exc, PermanentMessageError) else [str(exc)]
                    delivered = _publish_sink_dead_letter(
                        out_dlq,
                        kafka_config,
                        msg,
                        category,
                        details,
                        flush_timeout_s,
                    )
                    if delivered:
                        stats.sink_dead_lettered += 1
                        in_client.commit(message=msg, asynchronous=False)
                    else:
                        stats.dlq_failures += 1
                        blocked_partitions.add(part_key)
                    break
                except Exception as exc:
                    conn.rollback()
                    if attempt < max_transient_retries:
                        wait_s = min(retry_backoff_s * (2 ** attempt), max_retry_backoff_s)
                        stats.transient_retries += 1
                        logger.warning(
                            "Transient DB failure (topic=%s[%d]@%s, attempt %d/%d): %s; retrying in %.2fs",
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                            attempt + 1,
                            max_transient_retries + 1,
                            exc,
                            wait_s,
                        )
                        if _wait_backoff(wait_s, stop_event):
                            stats.interrupted = True
                            break
                        continue

                    stats.db_failures += 1
                    blocked_partitions.add(part_key)
                    logger.error(
                        "Database failure persisted after %d retries (topic=%s[%d]@%s): %s; offset left uncommitted",
                        max_transient_retries,
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        exc,
                    )
                    break

            if stats.interrupted:
                break

            if not persisted:
                continue

            stats.consumed += 1
            if inserted:
                if kind == "telemetry":
                    stats.telemetry_inserted += 1
                elif kind == "anomaly":
                    stats.anomalies_inserted += 1
                elif kind == "dead_letter":
                    stats.dead_letters_inserted += 1
            else:
                stats.duplicates_ignored += 1

            # Commit Kafka offset only after the PostgreSQL transaction has committed.
            in_client.commit(message=msg, asynchronous=False)

            if log_interval_s > 0 and (now - last_log) >= log_interval_s:
                logger.info(
                    "Sink stats: consumed=%d telemetry=%d anomalies=%d dlq=%d "
                    "duplicates=%d sink_dlq=%d dlq_failures=%d retries=%d db_failures=%d",
                    stats.consumed,
                    stats.telemetry_inserted,
                    stats.anomalies_inserted,
                    stats.dead_letters_inserted,
                    stats.duplicates_ignored,
                    stats.sink_dead_lettered,
                    stats.dlq_failures,
                    stats.transient_retries,
                    stats.db_failures,
                )
                last_log = now
    finally:
        in_client.close()
        if owns_conn:
            conn.close()
        stats.elapsed_seconds = round(time.monotonic() - start_wall, 3)

    logger.info(
        "Sink finished: consumed=%d telemetry=%d anomalies=%d dlq=%d "
        "duplicates=%d sink_dlq=%d dlq_failures=%d retries=%d db_failures=%d elapsed=%.2fs",
        stats.consumed,
        stats.telemetry_inserted,
        stats.anomalies_inserted,
        stats.dead_letters_inserted,
        stats.duplicates_ignored,
        stats.sink_dead_lettered,
        stats.dlq_failures,
        stats.transient_retries,
        stats.db_failures,
        stats.elapsed_seconds,
    )
    return stats

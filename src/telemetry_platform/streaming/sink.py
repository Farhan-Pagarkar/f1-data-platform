"""Kafka-to-PostgreSQL sink service with explicit transactions and idempotent writes."""

from __future__ import annotations

import logging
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
from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import deserialize_event

logger = logging.getLogger(__name__)


@dataclass
class SinkStats:
    """Summary metrics for the PostgreSQL sink consumer."""

    consumed: int = 0
    telemetry_inserted: int = 0
    anomalies_inserted: int = 0
    dead_letters_inserted: int = 0
    duplicates_ignored: int = 0
    rejected: int = 0
    db_failures: int = 0
    elapsed_seconds: float = 0.0
    interrupted: bool = False


def _build_consumer(config: KafkaConfig) -> Any:
    from confluent_kafka import Consumer

    return Consumer(config.to_consumer_config())


def _is_partition_eof(err: Any) -> bool:
    try:
        from confluent_kafka import KafkaError

        return err.code() == KafkaError._PARTITION_EOF
    except Exception:
        return getattr(err, "code", lambda: None)() == -191


def _persist_message(connection: Any, topic: str, payload: dict[str, Any], config: KafkaConfig) -> tuple[str, bool]:
    with connection.cursor() as cur:
        if topic == config.processed_topic:
            return "telemetry", insert_telemetry_event(cur, payload)
        if topic == config.anomalies_topic:
            return "anomaly", insert_telemetry_anomaly(cur, payload)
        if topic == config.dead_letter_topic:
            return "dead_letter", insert_dead_letter(cur, payload)
        raise ValueError(f"Unexpected topic received by sink: {topic!r}")


def run_postgres_sink(
    kafka_config: KafkaConfig,
    pg_config: PostgresConfig,
    *,
    max_messages: int | None = None,
    idle_timeout_s: float | None = None,
    poll_timeout_s: float = 1.0,
    log_interval_s: float = 5.0,
    consumer: Any = None,
    connection: Any = None,
    stop_event: threading.Event | None = None,
) -> SinkStats:
    """Consume processed, anomaly, and dead-letter topics and persist them to PostgreSQL.

    Database transactions are committed before Kafka offsets. On DB failure, the
    transaction is rolled back and the Kafka offset stays uncommitted.
    """
    if max_messages is not None and max_messages <= 0:
        raise ValueError(f"max_messages must be > 0, got {max_messages}")
    if idle_timeout_s is not None and idle_timeout_s <= 0:
        raise ValueError(f"idle_timeout_s must be > 0, got {idle_timeout_s}")

    topics = [
        kafka_config.processed_topic,
        kafka_config.anomalies_topic,
        kafka_config.dead_letter_topic,
    ]
    in_client = consumer or _build_consumer(kafka_config)
    owns_conn = connection is None
    conn = connection if connection is not None else connect_postgres(pg_config)

    stats = SinkStats()
    start_wall = time.monotonic()
    last_log = start_wall
    last_message_at = start_wall

    try:
        in_client.subscribe(topics)
        logger.info(
            "Sink subscribed to %s (group_id=%s) -> postgres=%s:%d/%s",
            topics,
            kafka_config.group_id,
            pg_config.host,
            pg_config.port,
            pg_config.dbname,
        )

        while True:
            if stop_event is not None and stop_event.is_set():
                stats.interrupted = True
                logger.info("Sink interrupted by signal; closing.")
                break

            if max_messages is not None and (stats.consumed + stats.rejected + stats.db_failures) >= max_messages:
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
            try:
                payload = deserialize_event(msg.value())
            except (ValueError, UnicodeDecodeError) as exc:
                stats.rejected += 1
                logger.warning(
                    "Rejected malformed sink payload (topic=%s partition=%s offset=%s): %s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                continue

            try:
                kind, inserted = _persist_message(conn, msg.topic(), payload, kafka_config)
                conn.commit()
            except ValueError as exc:
                conn.rollback()
                stats.rejected += 1
                logger.warning(
                    "Rejected invalid sink payload (topic=%s partition=%s offset=%s): %s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                continue
            except Exception as exc:
                conn.rollback()
                stats.db_failures += 1
                logger.error(
                    "Database failure persisting message (topic=%s partition=%s offset=%s): %s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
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
                    "duplicates=%d rejected=%d db_failures=%d",
                    stats.consumed,
                    stats.telemetry_inserted,
                    stats.anomalies_inserted,
                    stats.dead_letters_inserted,
                    stats.duplicates_ignored,
                    stats.rejected,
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
        "duplicates=%d rejected=%d db_failures=%d elapsed=%.2fs",
        stats.consumed,
        stats.telemetry_inserted,
        stats.anomalies_inserted,
        stats.dead_letters_inserted,
        stats.duplicates_ignored,
        stats.rejected,
        stats.db_failures,
        stats.elapsed_seconds,
    )
    return stats

"""Replay historical telemetry Parquet records into Kafka at configurable speeds."""

from __future__ import annotations

import logging
import math
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import (
    build_message_key,
    row_to_event,
    serialize_event,
    timestamp_to_epoch_ms,
)

logger = logging.getLogger(__name__)


@dataclass
class ReplayStats:
    """Summary metrics for a single telemetry replay execution."""

    selected_records: int = 0
    produced: int = 0
    delivered: int = 0
    failed: int = 0
    elapsed_seconds: float = 0.0
    first_timestamp: str | None = None
    last_timestamp: str | None = None
    drivers_seen: set[int] = field(default_factory=set)
    interrupted: bool = False

    @property
    def messages_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return round(self.delivered / self.elapsed_seconds, 2)


def validate_replay_speed(speed: float) -> float:
    """Ensure replay multiplier is a finite positive number."""
    if isinstance(speed, bool) or not isinstance(speed, (int, float)):
        raise ValueError(f"Replay speed must be numeric, got {type(speed).__name__}")
    value = float(speed)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Replay speed must be a finite number > 0, got {speed!r}")
    return value


def compute_replay_delay_seconds(
    prev_ts_ms: int | None,
    curr_ts_ms: int,
    speed: float,
) -> float:
    """Compute wall-clock sleep delay between consecutive event timestamps."""
    valid_speed = validate_replay_speed(speed)
    if prev_ts_ms is None or curr_ts_ms <= prev_ts_ms:
        return 0.0
    return ((curr_ts_ms - prev_ts_ms) / 1000.0) / valid_speed


def _parse_filter_timestamp(value: str | None, label: str) -> pd.Timestamp | None:
    if value is None:
        return None
    ts = pd.to_datetime(value, format="ISO8601", utc=True, errors="raise")
    if pd.isna(ts):
        raise ValueError(f"Invalid {label}: {value!r}")
    return ts


def load_replay_dataframe(
    input_path: Path | str,
    *,
    start_time: str | None = None,
    end_time: str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    """Load, filter, stably sort by (timestamp, driver_number), and optionally limit rows."""
    parquet_path = Path(input_path)
    if not parquet_path.exists():
        raise FileNotFoundError(f"Telemetry Parquet file not found: {parquet_path}")
    if limit is not None and limit <= 0:
        raise ValueError(f"limit must be > 0, got {limit}")

    start_ts = _parse_filter_timestamp(start_time, "start_time")
    end_ts = _parse_filter_timestamp(end_time, "end_time")
    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        raise ValueError("start_time must be earlier than or equal to end_time")

    # Apply Parquet predicate pushdown when filtering by timestamp to avoid unnecessary copies.
    filters = []
    if start_ts is not None:
        filters.append(("timestamp", ">=", start_ts))
    if end_ts is not None:
        filters.append(("timestamp", "<=", end_ts))

    table = pq.read_table(parquet_path, filters=filters or None)
    df = table.to_pandas()
    if df.empty:
        return df

    if "timestamp" not in df.columns or "driver_number" not in df.columns:
        raise ValueError("Input Parquet dataset must contain 'timestamp' and 'driver_number' columns.")

    # Use mergesort so ties on (timestamp, driver_number) keep deterministic input order.
    df = df.sort_values(
        by=["timestamp", "driver_number"],
        kind="mergesort",
        ignore_index=True,
    )
    if limit is not None and len(df) > limit:
        df = df.iloc[:limit]
    return df


def _build_producer(config: KafkaConfig) -> Any:
    from confluent_kafka import Producer

    return Producer(config.to_producer_config())


def _sleep_interruptible(
    seconds: float,
    stop_event: threading.Event | None,
    producer: Any,
) -> bool:
    """Wait up to seconds while servicing producer callbacks; return True if interrupted."""
    if seconds <= 0:
        return bool(stop_event and stop_event.is_set())

    deadline = time.monotonic() + seconds
    while True:
        if stop_event is not None and stop_event.is_set():
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        step = min(remaining, 0.05)
        producer.poll(0)
        if stop_event is not None:
            if stop_event.wait(step):
                return True
        else:
            time.sleep(step)


def replay_telemetry(
    input_path: Path | str,
    config: KafkaConfig,
    *,
    speed: float = 10.0,
    limit: int | None = None,
    start_time: str | None = None,
    end_time: str | None = None,
    log_interval_s: float = 5.0,
    producer: Any = None,
    stop_event: threading.Event | None = None,
) -> ReplayStats:
    """Replay canonical telemetry records to Kafka using monotonic-clock pacing."""
    valid_speed = validate_replay_speed(speed)
    df = load_replay_dataframe(
        input_path,
        start_time=start_time,
        end_time=end_time,
        limit=limit,
    )

    stats = ReplayStats(selected_records=int(len(df)))
    if df.empty:
        logger.warning("No telemetry records matched replay filters for %s", input_path)
        return stats

    client = producer or _build_producer(config)
    start_wall = time.monotonic()
    last_log = start_wall

    def _on_delivery(err: Any, msg: Any) -> None:
        if err is not None:
            stats.failed += 1
            logger.error("Delivery failed for topic %s: %s", config.topic, err)
        else:
            stats.delivered += 1

    prev_ts_ms: int | None = None
    next_send_at = time.monotonic()
    columns = list(df.columns)

    try:
        logger.info(
            "Starting replay: records=%d, speed=%.2fx, topic=%s, brokers=%s",
            stats.selected_records,
            valid_speed,
            config.topic,
            config.bootstrap_servers,
        )

        for values in df.itertuples(index=False, name=None):
            if stop_event is not None and stop_event.is_set():
                stats.interrupted = True
                logger.info("Replay interrupted by signal; flushing outstanding messages.")
                break

            row = dict(zip(columns, values))
            event = row_to_event(row)
            payload = serialize_event(event)
            key = build_message_key(event["session_key"], event["driver_number"]).encode("utf-8")
            curr_ts_ms = timestamp_to_epoch_ms(event["timestamp"])

            delay = compute_replay_delay_seconds(prev_ts_ms, curr_ts_ms, valid_speed)
            if delay > 0:
                next_send_at += delay
                sleep_for = next_send_at - time.monotonic()
                if _sleep_interruptible(sleep_for, stop_event, client):
                    stats.interrupted = True
                    logger.info("Replay interrupted during pacing sleep; flushing messages.")
                    break
            elif prev_ts_ms is None:
                next_send_at = time.monotonic()

            while True:
                try:
                    client.produce(
                        topic=config.topic,
                        key=key,
                        value=payload,
                        timestamp=curr_ts_ms,
                        on_delivery=_on_delivery,
                    )
                    break
                except BufferError:
                    # Wait briefly for librdkafka's internal queue to drain on backpressure.
                    client.poll(0.1)
                    if stop_event is not None and stop_event.is_set():
                        stats.interrupted = True
                        break

            if stats.interrupted:
                break

            stats.produced += 1
            if stats.first_timestamp is None:
                stats.first_timestamp = event["timestamp"]
            stats.last_timestamp = event["timestamp"]
            stats.drivers_seen.add(int(event["driver_number"]))
            prev_ts_ms = curr_ts_ms

            client.poll(0)
            now = time.monotonic()
            if log_interval_s > 0 and (now - last_log) >= log_interval_s:
                logger.info(
                    "Replay progress: produced=%d/%d delivered=%d failed=%d last_ts=%s",
                    stats.produced,
                    stats.selected_records,
                    stats.delivered,
                    stats.failed,
                    stats.last_timestamp,
                )
                last_log = now
    finally:
        flush_timeout = max(config.request_timeout_ms / 1000.0, 10.0)
        remaining = client.flush(flush_timeout)
        if remaining > 0:
            logger.warning("%d messages remained unflushed after %.1fs", remaining, flush_timeout)
        stats.elapsed_seconds = round(time.monotonic() - start_wall, 3)

    logger.info(
        "Replay finished: produced=%d delivered=%d failed=%d drivers=%d elapsed=%.2fs rate=%.1f msg/s",
        stats.produced,
        stats.delivered,
        stats.failed,
        len(stats.drivers_seen),
        stats.elapsed_seconds,
        stats.messages_per_second,
    )
    return stats

"""CLI entrypoints for Kafka topics, replay, stream processing, and PostgreSQL sink."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from pathlib import Path
from typing import Sequence

from telemetry_platform.storage.postgres import load_postgres_config
from telemetry_platform.streaming.config import load_kafka_config
from telemetry_platform.streaming.consumer import consume_telemetry
from telemetry_platform.streaming.processor import run_processor
from telemetry_platform.streaming.producer import replay_telemetry
from telemetry_platform.streaming.sink import run_postgres_sink
from telemetry_platform.streaming.topics import ensure_topics

DEFAULT_REPLAY_INPUT = Path("data/processed/2024_bahrain-grand-prix_r_telemetry.parquet")


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def _install_stop_handlers(stop_event: threading.Event) -> None:
    def _handle(signum: int, frame: object) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)


def build_kafka_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-kafka",
        description="Manage Kafka topics for the telemetry platform.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    topics_cmd = sub.add_parser(
        "topics",
        help="Create or verify raw, processed, anomalies, and dead-letter Kafka topics.",
    )
    topics_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    topics_cmd.add_argument("--topic", type=str, help="Optional single topic override")
    topics_cmd.add_argument("--partitions", type=int, help="Number of partitions (default: 4)")
    topics_cmd.add_argument(
        "--replication-factor", type=int, help="Replication factor (default: 1)"
    )
    topics_cmd.add_argument("--retention-ms", type=int, help="Topic retention in milliseconds")
    topics_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def kafka_main(argv: Sequence[str] | None = None) -> int:
    parser = build_kafka_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    config = load_kafka_config(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        partitions=args.partitions,
        replication_factor=args.replication_factor,
        retention_ms=args.retention_ms,
    )
    target_topics = (args.topic,) if args.topic else None
    results = ensure_topics(config, topics=target_topics)
    for topic_name, status in results.items():
        print(f"{topic_name}: {status}")
    return 0


def build_stream_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-stream",
        description="Replay historical F1 telemetry to Kafka or consume telemetry events.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    replay_cmd = sub.add_parser("replay", help="Replay processed Parquet telemetry into Kafka.")
    replay_cmd.add_argument(
        "--input",
        dest="input_path",
        type=Path,
        default=DEFAULT_REPLAY_INPUT,
        help="Path to processed canonical telemetry Parquet file",
    )
    replay_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    replay_cmd.add_argument("--topic", type=str, help="Destination topic (default: f1.telemetry.raw)")
    replay_cmd.add_argument(
        "--speed",
        type=float,
        default=10.0,
        help="Replay speed multiplier (e.g., 1, 5, 10, 50, 100)",
    )
    replay_cmd.add_argument("--limit", type=int, help="Maximum number of records to publish")
    replay_cmd.add_argument("--start-time", type=str, help="Inclusive ISO-8601 UTC start filter")
    replay_cmd.add_argument("--end-time", type=str, help="Inclusive ISO-8601 UTC end filter")
    replay_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")

    consume_cmd = sub.add_parser("consume", help="Consume and validate telemetry events from Kafka.")
    consume_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    consume_cmd.add_argument("--topic", type=str, help="Source topic (default: f1.telemetry.raw)")
    consume_cmd.add_argument(
        "--group-id", type=str, help="Consumer group ID (default: f1-telemetry-monitor)"
    )
    consume_cmd.add_argument(
        "--auto-offset-reset",
        choices=("earliest", "latest"),
        help="Offset reset policy when no committed offset exists",
    )
    consume_cmd.add_argument(
        "--max-messages", type=int, help="Stop after handling this many messages"
    )
    consume_cmd.add_argument(
        "--idle-timeout", type=float, help="Stop after this many seconds with no messages"
    )
    consume_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def stream_main(argv: Sequence[str] | None = None) -> int:
    parser = build_stream_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    stop_event = threading.Event()
    _install_stop_handlers(stop_event)

    if args.command == "replay":
        config = load_kafka_config(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
        )
        stats = replay_telemetry(
            args.input_path,
            config,
            speed=args.speed,
            limit=args.limit,
            start_time=args.start_time,
            end_time=args.end_time,
            stop_event=stop_event,
        )
        return 1 if stats.failed > 0 else 0

    config = load_kafka_config(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
    )
    consume_telemetry(
        config,
        max_messages=args.max_messages,
        idle_timeout_s=args.idle_timeout,
        stop_event=stop_event,
    )
    return 0


def build_process_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-process",
        description="Validate raw telemetry, detect anomalies, and route dead-letter events.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    consume_cmd = sub.add_parser("consume", help="Run the telemetry stream processor.")
    consume_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    consume_cmd.add_argument("--input-topic", type=str, help="Source topic (default: f1.telemetry.raw)")
    consume_cmd.add_argument(
        "--processed-topic", type=str, help="Processed output topic (default: f1.telemetry.processed)"
    )
    consume_cmd.add_argument(
        "--anomalies-topic", type=str, help="Anomaly output topic (default: f1.telemetry.anomalies)"
    )
    consume_cmd.add_argument(
        "--dead-letter-topic",
        type=str,
        help="Dead-letter output topic (default: f1.telemetry.dead-letter)",
    )
    consume_cmd.add_argument(
        "--group-id",
        type=str,
        default="f1-telemetry-processor",
        help="Consumer group ID (default: f1-telemetry-processor)",
    )
    consume_cmd.add_argument(
        "--auto-offset-reset",
        choices=("earliest", "latest"),
        help="Offset reset policy when no committed offset exists",
    )
    consume_cmd.add_argument(
        "--batch-size", type=int, default=50, help="Messages per delivery-confirmed batch"
    )
    consume_cmd.add_argument(
        "--max-messages", type=int, help="Stop after receiving this many messages"
    )
    consume_cmd.add_argument(
        "--idle-timeout", type=float, help="Stop after this many seconds with no messages"
    )
    consume_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def process_main(argv: Sequence[str] | None = None) -> int:
    parser = build_process_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    stop_event = threading.Event()
    _install_stop_handlers(stop_event)

    config = load_kafka_config(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.input_topic,
        processed_topic=args.processed_topic,
        anomalies_topic=args.anomalies_topic,
        dead_letter_topic=args.dead_letter_topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
    )
    stats = run_processor(
        config,
        batch_size=args.batch_size,
        max_messages=args.max_messages,
        idle_timeout_s=args.idle_timeout,
        stop_event=stop_event,
    )
    return 1 if stats.delivery_failures > 0 else 0


def build_sink_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1-sink",
        description="Persist processed, anomaly, and dead-letter Kafka events to PostgreSQL.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    consume_cmd = sub.add_parser("consume", help="Run the PostgreSQL sink consumer.")
    consume_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    consume_cmd.add_argument(
        "--sink-dead-letter-topic",
        type=str,
        help="Sink DLQ topic for permanently invalid messages (default: f1.telemetry.sink-dead-letter)",
    )
    consume_cmd.add_argument("--group-id", type=str, default="f1-telemetry-storage")
    consume_cmd.add_argument("--auto-offset-reset", choices=("earliest", "latest"))
    consume_cmd.add_argument(
        "--max-retries", type=int, default=3, help="Transient DB retries before leaving offset uncommitted"
    )
    consume_cmd.add_argument(
        "--retry-backoff", type=float, default=0.5, help="Initial retry backoff in seconds"
    )
    consume_cmd.add_argument("--pg-host", type=str, help="PostgreSQL host")
    consume_cmd.add_argument("--pg-port", type=int, help="PostgreSQL port")
    consume_cmd.add_argument("--pg-dbname", type=str, help="PostgreSQL database name")
    consume_cmd.add_argument("--pg-user", type=str, help="PostgreSQL username")
    consume_cmd.add_argument("--pg-connect-timeout", type=int, help="PostgreSQL connect timeout (s)")
    consume_cmd.add_argument(
        "--max-messages", type=int, help="Stop after handling this many messages"
    )
    consume_cmd.add_argument(
        "--idle-timeout", type=float, help="Stop after this many seconds with no messages"
    )
    consume_cmd.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def sink_main(argv: Sequence[str] | None = None) -> int:
    parser = build_sink_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose)

    stop_event = threading.Event()
    _install_stop_handlers(stop_event)

    kafka_config = load_kafka_config(
        bootstrap_servers=args.bootstrap_servers,
        sink_dead_letter_topic=args.sink_dead_letter_topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
    )
    pg_config = load_postgres_config(
        host=args.pg_host,
        port=args.pg_port,
        dbname=args.pg_dbname,
        user=args.pg_user,
        connect_timeout=args.pg_connect_timeout,
    )
    stats = run_postgres_sink(
        kafka_config,
        pg_config,
        max_messages=args.max_messages,
        idle_timeout_s=args.idle_timeout,
        max_transient_retries=args.max_retries,
        retry_backoff_s=args.retry_backoff,
        stop_event=stop_event,
    )
    return 1 if (stats.db_failures > 0 or stats.dlq_failures > 0) else 0


if __name__ == "__main__":
    raise SystemExit(stream_main())

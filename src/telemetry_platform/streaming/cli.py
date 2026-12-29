"""CLI entrypoints for Kafka topic management (`f1-kafka`) and streaming (`f1-stream`)."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from pathlib import Path
from typing import Sequence

from telemetry_platform.streaming.config import load_kafka_config
from telemetry_platform.streaming.consumer import consume_telemetry
from telemetry_platform.streaming.producer import replay_telemetry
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

    topics_cmd = sub.add_parser("topics", help="Create or verify the telemetry Kafka topic.")
    topics_cmd.add_argument("--bootstrap-servers", type=str, help="Kafka bootstrap servers")
    topics_cmd.add_argument("--topic", type=str, help="Topic name (default: f1.telemetry.raw)")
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
    results = ensure_topics(config)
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


if __name__ == "__main__":
    raise SystemExit(stream_main())

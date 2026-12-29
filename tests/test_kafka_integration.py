"""Optional Kafka integration test; skipped automatically when no broker is reachable."""

from __future__ import annotations

import os
import socket
import uuid
from pathlib import Path

import pytest

from telemetry_platform.streaming import (
    KafkaConfig,
    consume_telemetry,
    ensure_topics,
    replay_telemetry,
)


def _broker_reachable() -> bool:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    host_port = bootstrap.split(",")[0].strip()
    if ":" in host_port:
        host, port_str = host_port.rsplit(":", 1)
        port = int(port_str)
    else:
        host, port = host_port, 9092
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _broker_reachable(), reason="Kafka broker is not reachable")
def test_replay_and_consume_round_trip() -> None:
    parquet_path = Path("data/processed/2024_bahrain-grand-prix_r_telemetry.parquet")
    if not parquet_path.exists():
        pytest.skip("Processed 2024 Bahrain GP Parquet dataset not found locally.")

    topic = f"f1.telemetry.test.{uuid.uuid4().hex[:8]}"
    cfg = KafkaConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=topic,
        group_id=f"test-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        partitions=4,
        replication_factor=1,
    )
    ensure_topics(cfg)

    replay_stats = replay_telemetry(parquet_path, cfg, speed=1000.0, limit=50)
    assert replay_stats.failed == 0
    assert replay_stats.delivered == 50

    consume_stats = consume_telemetry(cfg, max_messages=50, idle_timeout_s=10.0)
    assert consume_stats.consumed == 50
    assert consume_stats.rejected == 0
    assert len(consume_stats.drivers_seen) >= 1

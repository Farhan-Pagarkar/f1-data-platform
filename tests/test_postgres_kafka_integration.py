"""Optional end-to-end integration test requiring both Kafka and PostgreSQL."""

from __future__ import annotations

import os
import socket
import uuid
from pathlib import Path

import pytest

from telemetry_platform.storage import connect_postgres, init_database, load_postgres_config
from telemetry_platform.streaming import (
    KafkaConfig,
    ensure_topics,
    replay_telemetry,
    run_postgres_sink,
    run_processor,
)


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def _services_available() -> bool:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")[0].strip()
    kafka_host, kafka_port = (bootstrap.rsplit(":", 1)[0], int(bootstrap.rsplit(":", 1)[1])) if ":" in bootstrap else (bootstrap, 9092)
    pg_host = os.getenv("POSTGRES_HOST", "localhost")
    pg_port = int(os.getenv("POSTGRES_PORT", "5432"))
    return _port_open(kafka_host, kafka_port) and _port_open(pg_host, pg_port)


@pytest.mark.skipif(not _services_available(), reason="Kafka and/or PostgreSQL not reachable")
def test_kafka_processor_postgres_pipeline_round_trip() -> None:
    parquet_path = Path("data/processed/2024_bahrain-grand-prix_r_telemetry.parquet")
    if not parquet_path.exists():
        pytest.skip("Processed 2024 Bahrain GP Parquet dataset not found locally.")

    suffix = uuid.uuid4().hex[:8]
    kafka_cfg = KafkaConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=f"f1.telemetry.raw.test.{suffix}",
        processed_topic=f"f1.telemetry.processed.test.{suffix}",
        anomalies_topic=f"f1.telemetry.anomalies.test.{suffix}",
        dead_letter_topic=f"f1.telemetry.dlq.test.{suffix}",
        sink_dead_letter_topic=f"f1.telemetry.sink-dlq.test.{suffix}",
        group_id=f"test-pipeline-{suffix}",
        auto_offset_reset="earliest",
        partitions=4,
        replication_factor=1,
    )
    pg_cfg = load_postgres_config()
    ensure_topics(kafka_cfg)
    init_database(pg_cfg)

    replay_stats = replay_telemetry(parquet_path, kafka_cfg, speed=1000.0, limit=20)
    assert replay_stats.failed == 0

    proc_stats = run_processor(kafka_cfg, batch_size=20, max_messages=20, idle_timeout_s=5.0)
    assert proc_stats.delivery_failures == 0
    assert proc_stats.processed == 20

    sink_stats = run_postgres_sink(kafka_cfg, pg_cfg, max_messages=20, idle_timeout_s=5.0)
    assert sink_stats.db_failures == 0
    assert sink_stats.telemetry_inserted >= 0

    with connect_postgres(pg_cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM telemetry_events")
            count = cur.fetchone()[0]
    assert count >= 20

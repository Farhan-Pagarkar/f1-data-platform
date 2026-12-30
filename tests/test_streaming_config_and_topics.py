"""Unit tests for Kafka config loading and topic initialization."""

from types import SimpleNamespace
from typing import Any

import pytest

from telemetry_platform.streaming import KafkaConfig, ensure_topics, load_kafka_config


class _FakeFuture:
    def __init__(self, exc: Exception | None = None) -> None:
        self._exc = exc

    def result(self) -> None:
        if self._exc is not None:
            raise self._exc


class _FakeAdmin:
    def __init__(self, existing_topics: list[str]) -> None:
        self.existing_topics = existing_topics
        self.created: list[Any] = []

    def list_topics(self, timeout: float = 10.0) -> Any:
        return SimpleNamespace(topics={t: object() for t in self.existing_topics})

    def create_topics(self, topics: list[Any], operation_timeout: float = 10.0) -> dict[str, _FakeFuture]:
        self.created.extend(topics)
        return {t.topic: _FakeFuture() for t in topics}


def test_kafka_config_defaults_and_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
    monkeypatch.setenv("KAFKA_TELEMETRY_TOPIC", "f1.custom")
    monkeypatch.setenv("KAFKA_PARTITIONS", "6")

    cfg = load_kafka_config(group_id="custom-group")
    assert cfg.bootstrap_servers == "broker:29092"
    assert cfg.topic == "f1.custom"
    assert cfg.partitions == 6
    assert cfg.group_id == "custom-group"

    producer_cfg = cfg.to_producer_config()
    assert producer_cfg["acks"] == "all"
    assert producer_cfg["enable.idempotence"] is True

    consumer_cfg = cfg.to_consumer_config()
    assert consumer_cfg["enable.auto.commit"] is False
    assert consumer_cfg["auto.offset.reset"] == "earliest"


def test_kafka_config_rejects_idempotence_without_acks_all() -> None:
    with pytest.raises(ValueError, match="acks='all'"):
        KafkaConfig(enable_idempotence=True, acks="1")


def test_ensure_topics_creates_missing_and_skips_existing() -> None:
    cfg = KafkaConfig(topic="f1.telemetry.raw", partitions=4, replication_factor=1)

    admin_new = _FakeAdmin(existing_topics=[])
    results_new = ensure_topics(cfg, admin_client=admin_new)
    assert results_new == {
        "f1.telemetry.raw": "created",
        "f1.telemetry.processed": "created",
        "f1.telemetry.anomalies": "created",
        "f1.telemetry.dead-letter": "created",
        "f1.telemetry.sink-dead-letter": "created",
    }
    assert len(admin_new.created) == 5
    assert admin_new.created[0].num_partitions == 4
    assert admin_new.created[0].replication_factor == 1

    admin_partial = _FakeAdmin(existing_topics=["f1.telemetry.raw", "f1.telemetry.processed"])
    results_partial = ensure_topics(cfg, admin_client=admin_partial)
    assert results_partial == {
        "f1.telemetry.raw": "exists",
        "f1.telemetry.processed": "exists",
        "f1.telemetry.anomalies": "created",
        "f1.telemetry.dead-letter": "created",
        "f1.telemetry.sink-dead-letter": "created",
    }
    assert len(admin_partial.created) == 3

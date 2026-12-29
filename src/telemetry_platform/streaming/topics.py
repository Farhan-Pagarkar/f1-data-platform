"""Kafka topic initialization and metadata inspection."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from telemetry_platform.streaming.config import KafkaConfig

logger = logging.getLogger(__name__)


def _build_admin_client(config: KafkaConfig) -> Any:
    from confluent_kafka.admin import AdminClient

    return AdminClient(config.to_admin_config())


def ensure_topics(
    config: KafkaConfig,
    *,
    topics: Sequence[str] | None = None,
    admin_client: Any = None,
) -> dict[str, str]:
    """Create missing telemetry topics with shared partition/retention settings."""
    client = admin_client or _build_admin_client(config)
    timeout_s = max(config.request_timeout_ms / 1000.0, 5.0)
    target_topics = tuple(dict.fromkeys(topics)) if topics is not None else config.required_topics()

    try:
        metadata = client.list_topics(timeout=timeout_s)
    except Exception as exc:
        raise RuntimeError(
            f"Unable to connect to Kafka broker at {config.bootstrap_servers}: {exc}"
        ) from exc

    existing = set(metadata.topics.keys())
    results: dict[str, str] = {}
    to_create: list[str] = []

    for topic_name in target_topics:
        if topic_name in existing:
            logger.info("Topic %r already exists.", topic_name)
            results[topic_name] = "exists"
        else:
            to_create.append(topic_name)

    if not to_create:
        return results

    from confluent_kafka.admin import NewTopic

    new_topics = [
        NewTopic(
            topic=name,
            num_partitions=config.partitions,
            replication_factor=config.replication_factor,
            config={"retention.ms": str(config.retention_ms)},
        )
        for name in to_create
    ]
    futures = client.create_topics(new_topics, operation_timeout=timeout_s)

    for topic_name, future in futures.items():
        try:
            future.result()
            logger.info(
                "Created topic %r (partitions=%d, replication_factor=%d, retention_ms=%d)",
                topic_name,
                config.partitions,
                config.replication_factor,
                config.retention_ms,
            )
            results[topic_name] = "created"
        except Exception as exc:
            # Handle races where another process created the topic between list and create.
            if "TOPIC_ALREADY_EXISTS" in str(exc) or "already exists" in str(exc).lower():
                logger.info("Topic %r already exists.", topic_name)
                results[topic_name] = "exists"
            else:
                raise RuntimeError(f"Failed to create Kafka topic {topic_name!r}: {exc}") from exc

    return results

"""Kafka topic initialization and metadata inspection."""

from __future__ import annotations

import logging
from typing import Any

from telemetry_platform.streaming.config import KafkaConfig

logger = logging.getLogger(__name__)


def _build_admin_client(config: KafkaConfig) -> Any:
    from confluent_kafka.admin import AdminClient

    return AdminClient(config.to_admin_config())


def ensure_topics(
    config: KafkaConfig,
    *,
    admin_client: Any = None,
) -> dict[str, str]:
    """Create the configured telemetry topic if missing; return status per topic."""
    client = admin_client or _build_admin_client(config)
    timeout_s = max(config.request_timeout_ms / 1000.0, 5.0)

    try:
        metadata = client.list_topics(timeout=timeout_s)
    except Exception as exc:
        raise RuntimeError(
            f"Unable to connect to Kafka broker at {config.bootstrap_servers}: {exc}"
        ) from exc

    existing = set(metadata.topics.keys())
    if config.topic in existing:
        logger.info("Topic %r already exists.", config.topic)
        return {config.topic: "exists"}

    from confluent_kafka.admin import NewTopic

    new_topic = NewTopic(
        topic=config.topic,
        num_partitions=config.partitions,
        replication_factor=config.replication_factor,
        config={"retention.ms": str(config.retention_ms)},
    )
    futures = client.create_topics([new_topic], operation_timeout=timeout_s)
    results: dict[str, str] = {}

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

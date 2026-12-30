"""Single-process in-memory Kafka-to-WebSocket broadcaster."""

from __future__ import annotations

import asyncio
import logging
import threading
import uuid
from dataclasses import dataclass
from typing import Any

from telemetry_platform.streaming.config import KafkaConfig
from telemetry_platform.streaming.events import deserialize_event

logger = logging.getLogger(__name__)


@dataclass
class ClientSubscription:
    """Bounded queue and filter criteria for one connected WebSocket client."""

    client_id: str
    session_key: int
    driver_number: int | None
    queue: asyncio.Queue[dict[str, Any] | None]


def _default_consumer_factory(config: KafkaConfig) -> Any:
    from confluent_kafka import Consumer

    consumer_cfg = config.to_consumer_config()
    return Consumer(consumer_cfg)


def _is_partition_eof(err: Any) -> bool:
    try:
        from confluent_kafka import KafkaError

        return err.code() == KafkaError._PARTITION_EOF
    except Exception:
        return getattr(err, "code", lambda: None)() == -191


class TelemetryBroadcaster:
    """Broadcasts `f1.telemetry.processed` events to subscribed WebSocket clients.

    Designed for a single API process with one worker. Kafka polling runs on a
    background thread and forwards matching events into client queues via the
    event loop. Slow clients whose bounded queue fills up are disconnected
    without blocking other clients.
    """

    def __init__(
        self,
        kafka_config: KafkaConfig,
        *,
        enabled: bool = True,
        client_queue_size: int = 200,
        consumer_factory: Any = None,
    ) -> None:
        self.kafka_config = kafka_config
        self.enabled = enabled
        self.client_queue_size = client_queue_size
        self._consumer_factory = consumer_factory or _default_consumer_factory

        self._clients: dict[str, ClientSubscription] = {}
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

        self.kafka_status: str = "disabled" if not enabled else "stopped"
        self.messages_broadcast: int = 0
        self.slow_client_disconnects: int = 0

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        """Start the background Kafka consumer thread without blocking API startup."""
        self._loop = loop
        if not self.enabled:
            self.kafka_status = "disabled"
            return

        if self._thread is not None and self._thread.is_alive():
            return

        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_consumer_loop,
            name="kafka-ws-broadcaster",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Stop the background consumer thread and signal all connected clients to close."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

        if self.enabled:
            self.kafka_status = "stopped"

        with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()

        for sub in clients:
            self._enqueue_close_sentinel(sub)

    def register(self, session_key: int, driver_number: int | None = None) -> ClientSubscription:
        """Create and register a bounded subscription queue for a WebSocket client."""
        client_id = uuid.uuid4().hex
        sub = ClientSubscription(
            client_id=client_id,
            session_key=session_key,
            driver_number=driver_number,
            queue=asyncio.Queue(maxsize=self.client_queue_size),
        )
        with self._lock:
            self._clients[client_id] = sub
        return sub

    def unregister(self, client_id: str) -> None:
        """Remove a disconnected client without affecting other subscribers."""
        with self._lock:
            self._clients.pop(client_id, None)

    def status_snapshot(self) -> dict[str, Any]:
        with self._lock:
            connected = len(self._clients)
        return {
            "kafka_status": self.kafka_status,
            "topic": self.kafka_config.processed_topic,
            "consumer_group": self.kafka_config.group_id,
            "connected_clients": connected,
            "messages_broadcast": self.messages_broadcast,
            "slow_client_disconnects": self.slow_client_disconnects,
            "mode": "single-process-in-memory",
        }

    def publish_event(self, event: dict[str, Any]) -> int:
        """Deliver one processed event to matching client queues on the event loop."""
        loop = self._loop
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(self._dispatch_on_loop, event)
            return 1
        return self._dispatch_on_loop(event)

    def _dispatch_on_loop(self, event: dict[str, Any]) -> int:
        ev_session = event.get("session_key")
        ev_driver = event.get("driver_number")

        with self._lock:
            targets = [
                sub
                for sub in self._clients.values()
                if sub.session_key == ev_session
                and (sub.driver_number is None or sub.driver_number == ev_driver)
            ]

        delivered = 0
        slow_clients: list[ClientSubscription] = []
        for sub in targets:
            try:
                sub.queue.put_nowait(event)
                delivered += 1
            except asyncio.QueueFull:
                slow_clients.append(sub)

        if slow_clients:
            with self._lock:
                for sub in slow_clients:
                    self._clients.pop(sub.client_id, None)
            self.slow_client_disconnects += len(slow_clients)
            for sub in slow_clients:
                logger.warning(
                    "Disconnecting slow WebSocket client %s (queue full, session=%s)",
                    sub.client_id,
                    sub.session_key,
                )
                self._put_close_sentinel_now(sub)

        self.messages_broadcast += delivered
        return delivered

    def _put_close_sentinel_now(self, sub: ClientSubscription) -> None:
        try:
            sub.queue.put_nowait(None)
        except asyncio.QueueFull:
            try:
                sub.queue.get_nowait()
                sub.queue.put_nowait(None)
            except (asyncio.QueueEmpty, asyncio.QueueFull):
                pass

    def _enqueue_close_sentinel(self, sub: ClientSubscription) -> None:
        loop = self._loop
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(self._put_close_sentinel_now, sub)
        else:
            self._put_close_sentinel_now(sub)

    def _run_consumer_loop(self) -> None:
        consumer = None
        try:
            consumer = self._consumer_factory(self.kafka_config)
            consumer.subscribe([self.kafka_config.processed_topic])
            self.kafka_status = "running"
            logger.info(
                "WebSocket broadcaster subscribed to %s (group_id=%s)",
                self.kafka_config.processed_topic,
                self.kafka_config.group_id,
            )
        except Exception as exc:
            self.kafka_status = "unavailable"
            logger.warning("Kafka broadcaster unavailable; REST API stays active: %s", exc)
            return

        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                err = msg.error()
                if err is not None:
                    if _is_partition_eof(err):
                        continue
                    self.kafka_status = "unavailable"
                    logger.error("Kafka broadcaster poll error: %s", err)
                    continue

                self.kafka_status = "running"
                try:
                    event = deserialize_event(msg.value())
                except (ValueError, UnicodeDecodeError) as exc:
                    logger.warning("Skipping invalid event in WebSocket broadcaster: %s", exc)
                    continue

                self.publish_event(event)
        except Exception as exc:
            self.kafka_status = "unavailable"
            logger.error("Kafka broadcaster stopped unexpectedly: %s", exc)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

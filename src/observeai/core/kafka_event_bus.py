"""Apache Kafka implementation of the ObserveAI EventBus interface.

Provides enterprise-grade, distributed event processing with durability
guarantees, multi-consumer groups, and horizontal scaling. Best for
immense-scale infrastructure with thousands of services.

Requires: pip install aiokafka
"""
import asyncio
import json
import logging
from collections import defaultdict
from typing import Callable, Awaitable, Any

logger = logging.getLogger(__name__)

try:
    from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
except ImportError:
    raise ImportError("Kafka event bus requires the 'aiokafka' package. Install with: pip install aiokafka")


class KafkaEventBus:
    """Drop-in replacement for EventBus using Apache Kafka."""

    def __init__(self, bootstrap_servers: str = "localhost:9092", group_id: str = "observeai"):
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._subscribers: dict[str, list[Callable]] = defaultdict(list)
        self._queues: dict[str, asyncio.Queue] = defaultdict(asyncio.Queue)
        self._running = False
        self._tasks: list[asyncio.Task] = []
        self._active_topics: set[str] = set()
        self._producer: AIOKafkaProducer | None = None

    def subscribe(self, topic: str, callback: Callable[[dict], Awaitable[Any]]):
        """Register a callback for a specific topic."""
        self._subscribers[topic].append(callback)
        logger.info(f"[Kafka] Subscribed to topic: {topic}")

    def get_queue(self, topic: str) -> asyncio.Queue:
        """Return the internal queue for a topic."""
        return self._queues[topic]

    def get_subscriber_count(self, topic: str) -> int:
        """Return the number of callbacks registered for a topic."""
        return len(self._subscribers.get(topic, []))

    async def _ensure_producer(self):
        """Ensure Kafka producer is started."""
        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await self._producer.start()
            logger.info(f"[Kafka] Producer connected to {self._bootstrap_servers}")

    async def publish(self, topic: str, message: dict):
        """Publish a message to a Kafka topic."""
        await self._ensure_producer()
        await self._producer.send_and_wait(topic, message)
        logger.debug(f"[Kafka] Published to {topic}")

    async def _process_topic(self, topic: str):
        """Background task to consume messages from a Kafka topic."""
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self._group_id,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        await consumer.start()
        logger.info(f"[Kafka] Consumer started for topic: {topic}")

        try:
            while self._running:
                try:
                    result = await asyncio.wait_for(
                        consumer.getmany(timeout_ms=1000, max_records=10),
                        timeout=5.0,
                    )

                    for tp, messages in result.items():
                        for msg in messages:
                            data = msg.value
                            callbacks = self._subscribers.get(topic, [])
                            for callback in callbacks:
                                try:
                                    await callback(data)
                                except Exception as e:
                                    logger.error(f"[Kafka] Error in callback for {topic}: {e}")
                except asyncio.TimeoutError:
                    continue
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    logger.error(f"[Kafka] Error consuming {topic}: {e}")
                    await asyncio.sleep(1)
        finally:
            await consumer.stop()
            logger.info(f"[Kafka] Consumer stopped for topic: {topic}")

    async def start(self):
        """Start consuming from all subscribed topics."""
        self._running = True
        await self._ensure_producer()
        for topic in self._subscribers.keys():
            if topic not in self._active_topics:
                task = asyncio.create_task(self._process_topic(topic))
                self._tasks.append(task)
                self._active_topics.add(topic)
                logger.info(f"[Kafka] Started consumer for topic: {topic}")

    async def stop(self):
        """Stop all consumers and the producer."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._active_topics.clear()
        if self._producer:
            await self._producer.stop()
            self._producer = None
        logger.info("[Kafka] Event bus stopped")
